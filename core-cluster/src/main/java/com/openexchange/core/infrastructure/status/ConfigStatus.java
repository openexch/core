// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.status;

import com.openexchange.core.domain.CoreConfigReportView;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;

/**
 * An immutable copy of the core's recorded config, as one {@code config-status.json} carries it: built on the apply
 * thread from replicated state only (every field of the recorded CoreConfig, of each market's RiskConfigSet record, of
 * the limits record, the money-journal switch and the ME binding) plus the
 * position and cluster time it is valid at, then handed to the {@link ConfigStatusWriter} thread. Not the gate, not
 * the breaker (state, not config), no balances, no user data. Rows ascend by id, as the recorded config keeps them.
 *
 * @param appliedAt   the cluster timestamp (the cluster's time unit) of the entry that applied the config; null when
 *                    unknown (after a snapshot load: the snapshot does not carry that entry)
 * @param logPosition the frame-end log position of that entry; null when unknown, as {@code appliedAt}
 */
public record ConfigStatus(long genesisId, long configVersion, long behaviourVersion, long maxWireVersion,
                           boolean moneyJournalEnabled, Long appliedAt, Long logPosition, List<AssetRow> assets, List<MarketRow> markets,
                           List<RiskRow> risk,
                           long limitsVersion, long requestTtlMs, int requestPerUserCap, int orderEventRingCapacity,
                           MeBinding meBinding, List<CoreConfigReportView.Source> sources) {

    /** The ME binding the core keeps (FeedState); null in the document while the feed is unbound. */
    public record MeBinding(long boundMeEpoch, long meConfigVersion, long meBehaviorVersion, long meLedgerCapacity,
                            int meMaxWireVersion) { }

    public record AssetRow(int assetId, String code, int scale) { }

    public record MarketRow(int marketId, String symbol, int baseAssetId, int quoteAssetId, long tickSize, long minPrice,
                            long maxPrice, long lotSize, long meEpoch) {
        public MarketRow(int marketId, String symbol, int baseAssetId, int quoteAssetId, long tickSize, long minPrice,
                         long maxPrice, long lotSize) {
            this(marketId, symbol, baseAssetId, quoteAssetId, tickSize, minPrice, maxPrice, lotSize, 0);
        }
    }

    /** The market's whole replicated RiskConfigSet record ({@code riskConfigVersion} is its configVersion). */
    public record RiskRow(int marketId, long riskConfigVersion, long minQuantity, long maxQuantity, long minNotional,
                          long maxNotional, int priceCollarBps, int maxOrdersPerSec, int maxOrdersPerMin,
                          int maxOpenOrders, long maxPositionPerMarket, int marketBuySlippageBps) { }

    /**
     * The whole recorded risk table, including the limits absent from a v12 CoreConfigReport.
     * The node endpoint hashes this immutable snapshot off the apply thread. The canonical input
     * is ASCII decimal, in market id order, bound to this genesis and each row's version.
     */
    public String riskDigest() {
        final StringBuilder b = new StringBuilder("core-risk-v1|genesisId=").append(genesisId)
                .append("|markets=").append(risk.size());
        for (final RiskRow r : risk) {
            b.append('|').append(r.marketId()).append(',').append(r.riskConfigVersion())
                    .append(',').append(r.minQuantity()).append(',').append(r.maxQuantity())
                    .append(',').append(r.minNotional()).append(',').append(r.maxNotional())
                    .append(',').append(r.priceCollarBps()).append(',').append(r.maxOrdersPerSec())
                    .append(',').append(r.maxOrdersPerMin()).append(',').append(r.maxOpenOrders())
                    .append(',').append(r.maxPositionPerMarket()).append(',').append(r.marketBuySlippageBps());
        }
        try {
            final byte[] bytes = b.toString().getBytes(StandardCharsets.US_ASCII);
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (final NoSuchAlgorithmException e) {
            throw new IllegalStateException(e); // SHA-256 is mandatory on the JVM
        }
    }

    public ConfigStatus {
        assets = List.copyOf(assets);
        markets = List.copyOf(markets);
        risk = List.copyOf(risk);
        sources = List.copyOf(sources);
    }

    /**
     * Copy the recorded config out of {@code view} (read only, on the thread that owns it). Null when no CoreConfig is
     * recorded: a virgin member writes nothing.
     */
    public static ConfigStatus of(final CoreConfigReportView view, final Long appliedAt, final Long logPosition) {
        if (view.configVersion() == 0L) {
            return null;
        }
        final int assetCount = view.assetCount();
        final AssetRow[] assets = new AssetRow[assetCount];
        for (int i = 0; i < assetCount; i++) {
            assets[i] = new AssetRow(view.assetId(i), view.assetCode(i), view.assetScale(i));
        }
        final int marketCount = view.marketCount();
        final MarketRow[] markets = new MarketRow[marketCount];
        final RiskRow[] risk = new RiskRow[marketCount];
        for (int i = 0; i < marketCount; i++) {
            markets[i] = new MarketRow(view.marketId(i), view.symbol(i), view.baseAssetId(i), view.quoteAssetId(i),
                    view.tickSize(i), view.minPrice(i), view.maxPrice(i), view.lotSize(i), view.meEpoch(i));
            risk[i] = new RiskRow(view.marketId(i), view.riskConfigVersion(i), view.minQuantity(i), view.maxQuantity(i),
                    view.minNotional(i), view.maxNotional(i), view.priceCollarBps(i), view.maxOrdersPerSec(i),
                    view.maxOrdersPerMin(i), view.maxOpenOrders(i), view.maxPositionPerMarket(i),
                    view.marketBuySlippageBps(i));
        }
        final List<CoreConfigReportView.Source> sources = new java.util.ArrayList<>();
        for (int i = 0; i < view.sourceCount(); i++) {
            sources.add(view.source(i));
        }
        return new ConfigStatus(view.genesisId(), view.configVersion(), view.behaviorVersion(), view.maxWireVersion(),
                view.moneyJournalEnabled(), appliedAt, logPosition, List.of(assets), List.of(markets), List.of(risk), view.limitsVersion(),
                view.requestTtlMs(),
                view.requestPerUserCap(), view.orderEventRingCapacity(),
                view.boundMeEpoch() == 0L ? null : new MeBinding(view.boundMeEpoch(), view.meConfigVersion(),
                        view.meBehaviorVersion(), view.meLedgerCapacity(), view.meMaxWireVersion()), sources);
    }
}
