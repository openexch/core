// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;

/** In market ID order from 1. Asset IDs are dense from 0. */
record ProjectorCatalog(long genesisId, int assetCount, List<Pair> pairs) {
    record Pair(int base, int quote) {}

    static ProjectorCatalog fromEnv() {
        return parse(System.getenv("PROJECTOR_CORE_GENESIS_ID"), System.getenv("PROJECTOR_MARKET_ASSETS"));
    }

    static ProjectorCatalog parse(String id, String mapping) {
        long genesis = id == null ? 0 : Long.parseLong(id);
        if (genesis < 0 || (genesis == 0 && (mapping != null || id != null))) {
            throw new IllegalArgumentException("PROJECTOR_CORE_GENESIS_ID must be positive for a catalog");
        }
        if (mapping == null) {
            return new ProjectorCatalog(genesis, 0, List.of());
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

    // A restart is read-only. Never reinterpret even a single historical settle.
    void bind(Connection db) throws SQLException {
        if (!db.getAutoCommit()) {
            throw new SQLException("catalog binding requires a dedicated connection");
        }
        db.setAutoCommit(false);
        try (var sql = db.createStatement()) {
            sql.execute("LOCK TABLE money_catalog, money_market_asset IN SHARE ROW EXCLUSIVE MODE");
            boolean bound;
            try (var rs = sql.executeQuery("SELECT genesis_id, asset_count FROM money_catalog")) {
                bound = rs.next();
                if (bound && (genesisId != rs.getLong(1) || assetCount != rs.getInt(2))) {
                    throw new ProjectorSchema.Refused("money history belongs to a different catalog");
                }
            }
            if (!bound && !pairs.isEmpty()) {
                sql.execute("LOCK TABLE money_journal IN SHARE ROW EXCLUSIVE MODE");
                try (var rs = sql.executeQuery("SELECT EXISTS (SELECT FROM money_journal) OR "
                        + "EXISTS (SELECT FROM money_journal_pruned_totals) OR "
                        + "NOT EXISTS (SELECT FROM money_journal_pruned WHERE singleton AND through_seq = 0)")) {
                    if (!rs.next() || rs.getBoolean(1)) {
                        throw new ProjectorSchema.Refused("cannot assign a catalog over existing history");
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
            if (!pairs.isEmpty()) {
                try (var rs = sql.executeQuery("SELECT market_id, base_asset_id, quote_asset_id "
                        + "FROM money_market_asset ORDER BY market_id")) {
                    for (int i = 0; i < pairs.size(); i++) {
                        if (!rs.next() || rs.getInt(1) != i + 1 || rs.getInt(2) != pairs.get(i).base()
                                || rs.getInt(3) != pairs.get(i).quote()) {
                            throw new ProjectorSchema.Refused("market asset mismatch for market " + (i + 1));
                        }
                    }
                    if (rs.next()) {
                        throw new ProjectorSchema.Refused("extra market in money history");
                    }
                }
            }
            db.commit();
        } catch (SQLException | RuntimeException e) {
            db.rollback();
            throw e;
        } finally {
            db.setAutoCommit(true);
        }
    }
}
