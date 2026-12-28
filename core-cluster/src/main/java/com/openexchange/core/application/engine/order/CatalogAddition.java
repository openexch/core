// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.config.CoreConfigStateMachine;
import com.openexchange.core.domain.FixedPoint;
import com.openexchange.core.domain.commands.AddMarketCommand;
import com.openexchange.core.domain.commands.CoreConfigCommand;
import com.openexchange.core.domain.commands.CoreConfigCommand.AssetDef;
import com.openexchange.core.domain.commands.CoreConfigCommand.MarketDef;
import com.openexchange.core.domain.commands.RiskConfigSetCommand;

import java.util.Arrays;

/**
 * Judges one market, with the assets it brings, against a recorded catalog. Read only: the caller installs the
 * {@link #catalog}. Existing rows never move, so only the next market id and the next asset ids are taken.
 *
 * @param refusal why the market is not added, or null
 * @param catalog the recorded config with the new rows and the next configVersion; null with a refusal
 */
public record CatalogAddition(String refusal, CoreConfigCommand catalog) {

    /** A market has two assets, so it brings at most two. */
    public static final int MAX_NEW_ASSETS = 2;
    /** The highest configVersion the wire carries (uint32 without its null value). */
    static final long MAX_CONFIG_VERSION = 0xFFFF_FFFEL;

    /** {@code recorded} is the config in force; the caller has checked the genesis and the version {@code c} names. */
    public static CatalogAddition judge(final CoreConfigCommand recorded, final AddMarketCommand c) {
        final CoreConfigCommand candidate = new CoreConfigCommand();
        final String refusal = refusal(recorded, c, candidate);
        return new CatalogAddition(refusal, refusal == null ? candidate : null);
    }

    private static String refusal(final CoreConfigCommand recorded, final AddMarketCommand c,
                                  final CoreConfigCommand candidate) {
        final MarketDef market = c.market();
        final int marketId = recorded.markets.length + 1;
        if (market.marketId() != marketId) {
            return "marketId " + market.marketId() + " is not the next one, " + marketId;
        }
        if (c.newAssets().length > MAX_NEW_ASSETS) {
            return "more than " + MAX_NEW_ASSETS + " new assets, the most a market brings"; // the decoder stops at the first extra one
        }
        final int firstAsset = recorded.assets.length;
        for (int i = 0; i < c.newAssets().length; i++) {
            final int id = c.newAssets()[i].assetId();
            if (id != firstAsset + i) {
                return "new assetId " + id + " is not the next one, " + (firstAsset + i);
            }
            if (market.baseAssetId() != id && market.quoteAssetId() != id) {
                return "new asset " + id + " is neither the base nor the quote of the market";
            }
        }
        if (recorded.configVersion >= MAX_CONFIG_VERSION) {
            return "configVersion " + recorded.configVersion + " is the last one";
        }
        candidate.genesisId = recorded.genesisId;
        candidate.configVersion = recorded.configVersion + 1;
        candidate.behaviorVersion = recorded.behaviorVersion;
        candidate.maxWireVersion = recorded.maxWireVersion;
        candidate.assets = Arrays.copyOf(recorded.assets, firstAsset + c.newAssets().length);
        System.arraycopy(c.newAssets(), 0, candidate.assets, firstAsset, c.newAssets().length);
        candidate.markets = Arrays.copyOf(recorded.markets, marketId);
        candidate.markets[marketId - 1] = market;
        final String catalog = CoreConfigStateMachine.catalogError(candidate);
        return catalog != null ? catalog : riskRefusal(market, c.risk(), c.examplePrice(), c.exampleQuantity());
    }

    private static String riskRefusal(final MarketDef market, final RiskConfigSetCommand r, final long price,
                                      final long quantity) {
        if (r.configVersion != 1 || r.marketId != market.marketId()
                || !MarketRisk.valid(r.minQuantity, r.maxQuantity, r.minNotional, r.maxNotional, r.priceCollarBps,
                r.maxOrdersPerSec, r.maxOrdersPerMin, r.maxOpenOrders, r.maxPositionPerMarket, r.marketBuySlippageBps)) {
            return "invalid risk record";
        }
        final long lot = market.lotSize();
        if (!FixedPoint.multiplyFits(market.minPrice(), lot) || FixedPoint.multiply(market.minPrice(), lot) == 0) {
            return "one lot can have a zero or unrepresentable quote value";
        }
        // The limits can each be valid and still leave no order between them, so one concrete order has to pass.
        if (price < market.minPrice() || price > market.maxPrice() || price % market.tickSize() != 0
                || quantity % lot != 0 || quantity < r.minQuantity || quantity > r.maxQuantity
                || quantity > r.maxPositionPerMarket || !FixedPoint.multiplyFits(price, quantity)) {
            return "the example order " + quantity + " at " + price + " is outside the row or its limits";
        }
        final long notional = FixedPoint.multiply(price, quantity);
        return notional >= r.minNotional && notional <= r.maxNotional ? null
                : "the example order's notional " + notional + " is outside " + r.minNotional + ".." + r.maxNotional;
    }

    /** The recorded catalog already has the row of {@code c} and every asset it names, unchanged. */
    public static boolean recorded(final CoreConfigStateMachine config, final AddMarketCommand c) {
        if (!c.market().equals(config.market(c.market().marketId()))) {
            return false;
        }
        for (final AssetDef a : c.newAssets()) {
            if (!config.validAsset(a.assetId()) || !a.equals(config.recorded().assets[a.assetId()])) {
                return false;
            }
        }
        return true;
    }
}
