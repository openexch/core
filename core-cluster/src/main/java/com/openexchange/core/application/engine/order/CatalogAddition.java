// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.config.CoreConfigStateMachine;
import com.openexchange.core.domain.FixedPoint;
import com.openexchange.core.domain.commands.CoreConfigCommand;
import com.openexchange.core.domain.commands.CoreConfigCommand.AssetDef;
import com.openexchange.core.domain.commands.CoreConfigCommand.MarketDef;
import com.openexchange.core.domain.commands.RiskConfigSetCommand;

import java.util.Arrays;

/**
 * Read-only preflight for one append to a recorded catalog. No new rows are exposed to
 * order entry or balance commands. Never submit the candidate as a replacement CoreConfig.
 */
record CatalogAddition(long genesisId, long configVersion, AssetDef asset, MarketDef market, Risk risk) {
    // Copy every field out of the reusable request before retaining a proposal.
    record Risk(long minQuantity, long maxQuantity, long minNotional, long maxNotional,
                int priceCollarBps, int maxOrdersPerSec, int maxOrdersPerMin, int maxOpenOrders,
                long maxPositionPerMarket, int marketBuySlippageBps) {
        static Risk initial(MarketDef market, RiskConfigSetCommand r) {
            if (r == null || r.configVersion != 1 || r.marketId != market.marketId()
                    || !MarketRisk.valid(r.minQuantity, r.maxQuantity, r.minNotional, r.maxNotional,
                    r.priceCollarBps, r.maxOrdersPerSec, r.maxOrdersPerMin, r.maxOpenOrders,
                    r.maxPositionPerMarket, r.marketBuySlippageBps)) {
                throw new IllegalArgumentException("missing or invalid initial risk");
            }
            long lot = market.lotSize();
            long minLots = 1 + (r.minQuantity - 1) / lot;
            long maxLots = Math.min(r.maxQuantity, r.maxPositionPerMarket) / lot;
            if (minLots > maxLots) {
                throw new IllegalArgumentException("no whole lot fits the initial position and quantity limits");
            }
            // Both products of a lot count and lot size are now bounded by maxQuantity.
            long smallest = minLots * lot;
            long largest = maxLots * lot;
            if (!FixedPoint.multiplyFits(market.minPrice(), smallest)
                    || FixedPoint.multiply(market.minPrice(), lot) == 0
                    || FixedPoint.multiply(market.minPrice(), smallest) > r.maxNotional
                    || (FixedPoint.multiplyFits(market.maxPrice(), largest)
                        && FixedPoint.multiply(market.maxPrice(), largest) < r.minNotional)) {
                throw new IllegalArgumentException("zero quote lot or disjoint notional bounds");
            }
            return new Risk(r.minQuantity, r.maxQuantity, r.minNotional, r.maxNotional, r.priceCollarBps,
                    r.maxOrdersPerSec, r.maxOrdersPerMin, r.maxOpenOrders, r.maxPositionPerMarket,
                    r.marketBuySlippageBps);
        }
    }

    static CatalogAddition prepare(CoreConfigStateMachine state, long expectedGenesis, long expectedVersion,
                                   AssetDef asset, MarketDef market, RiskConfigSetCommand risk) {
        CoreConfigCommand current = state.recorded();
        if (current == null || current.behaviorVersion != CoreConfigStateMachine.CATALOG_BEHAVIOR_VERSION
                || current.genesisId != expectedGenesis || current.configVersion != expectedVersion) {
            throw new IllegalArgumentException("missing, foreign or stale catalog");
        }
        if (market == null && (asset == null || risk != null)) {
            throw new IllegalArgumentException("expected an asset or a market with risk");
        }

        // Only the two tail IDs are available. Existing rows never move, even for
        // an asset code that sorts before every symbol in the recorded catalog.
        CoreConfigCommand candidate = new CoreConfigCommand();
        candidate.genesisId = current.genesisId;
        candidate.configVersion = current.configVersion;
        candidate.behaviorVersion = current.behaviorVersion;
        candidate.maxWireVersion = current.maxWireVersion;
        candidate.assets = current.assets;
        candidate.markets = current.markets;
        if (asset != null) {
            int id = current.assets.length;
            if (asset.assetId() != id || (market != null && market.baseAssetId() != id && market.quoteAssetId() != id)) {
                throw new IllegalArgumentException("unexpected or unrelated new asset ID");
            }
            candidate.assets = Arrays.copyOf(current.assets, id + 1);
            candidate.assets[id] = asset;
        }
        if (market != null) {
            int id = current.markets.length + 1;
            if (market.marketId() != id) {
                throw new IllegalArgumentException("unexpected new market ID");
            }
            candidate.markets = Arrays.copyOf(current.markets, id);
            candidate.markets[id - 1] = market;
        }
        String error = CoreConfigStateMachine.catalogError(candidate);
        if (error != null) {
            throw new IllegalArgumentException(error);
        }
        return new CatalogAddition(expectedGenesis, expectedVersion, asset, market,
                market == null ? null : Risk.initial(market, risk));
    }
}
