// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.status;

/**
 * The {@code oe-config-status/1} document of the core: one JSON object, UTF-8, fixed key order, no whitespace. An
 * integer is a JSON number when its magnitude is at most 2^53 - 1 (exact in every JSON reader), otherwise a string of
 * its decimal digits. {@code appliedAt} and {@code logPosition} are {@code null} when unknown (after a snapshot load).
 */
public final class ConfigStatusJson {

    public static final String FORMAT = "oe-config-status/1";
    public static final String ENGINE = "core";
    /** The largest magnitude written as a JSON number. */
    static final long MAX_EXACT = (1L << 53) - 1;

    private ConfigStatusJson() {
    }

    /**
     * @param member         this member's id
     * @param build          the build stamp the member reports on {@code /health}
     * @param writtenAtMicros wall time of the write, epoch microseconds (informative only)
     */
    public static String render(final ConfigStatus s, final int member, final String build, final long writtenAtMicros) {
        final StringBuilder b = new StringBuilder(4096);
        b.append('{');
        str(b, "format", FORMAT).append(',');
        str(b, "engine", ENGINE).append(',');
        num(b, "member", member).append(',');
        str(b, "build", build).append(',');
        num(b, "genesisId", s.genesisId()).append(',');
        num(b, "configVersion", s.configVersion()).append(',');
        num(b, "behaviourVersion", s.behaviourVersion()).append(',');
        num(b, "maxWireVersion", s.maxWireVersion()).append(',');
        key(b, "moneyJournalEnabled").append(s.moneyJournalEnabled()).append(',');
        nullable(b, "appliedAt", s.appliedAt()).append(',');
        nullable(b, "logPosition", s.logPosition()).append(',');
        num(b, "writtenAt", writtenAtMicros).append(',');
        key(b, "assets").append('[');
        for (int i = 0; i < s.assets().size(); i++) {
            final ConfigStatus.AssetRow a = s.assets().get(i);
            b.append(i == 0 ? "{" : ",{");
            num(b, "assetId", a.assetId()).append(',');
            str(b, "code", a.code()).append(',');
            num(b, "scale", a.scale()).append('}');
        }
        b.append("],");
        key(b, "markets").append('[');
        for (int i = 0; i < s.markets().size(); i++) {
            final ConfigStatus.MarketRow m = s.markets().get(i);
            b.append(i == 0 ? "{" : ",{");
            num(b, "marketId", m.marketId()).append(',');
            str(b, "symbol", m.symbol()).append(',');
            num(b, "baseAssetId", m.baseAssetId()).append(',');
            num(b, "quoteAssetId", m.quoteAssetId()).append(',');
            num(b, "tickSize", m.tickSize()).append(',');
            num(b, "minPrice", m.minPrice()).append(',');
            num(b, "maxPrice", m.maxPrice()).append(',');
            if (m.meEpoch() > 0) {
                num(b, "meEpoch", m.meEpoch()).append(',');
            }
            num(b, "lotSize", m.lotSize()).append('}');
        }
        b.append("],");
        key(b, "risk").append('[');
        for (int i = 0; i < s.risk().size(); i++) {
            final ConfigStatus.RiskRow r = s.risk().get(i);
            b.append(i == 0 ? "{" : ",{");
            num(b, "marketId", r.marketId()).append(',');
            num(b, "riskConfigVersion", r.riskConfigVersion()).append(',');
            num(b, "minQuantity", r.minQuantity()).append(',');
            num(b, "maxQuantity", r.maxQuantity()).append(',');
            num(b, "minNotional", r.minNotional()).append(',');
            num(b, "maxNotional", r.maxNotional()).append(',');
            num(b, "priceCollarBps", r.priceCollarBps()).append(',');
            num(b, "maxOrdersPerSec", r.maxOrdersPerSec()).append(',');
            num(b, "maxOrdersPerMin", r.maxOrdersPerMin()).append(',');
            num(b, "maxOpenOrders", r.maxOpenOrders()).append(',');
            num(b, "maxPositionPerMarket", r.maxPositionPerMarket()).append(',');
            num(b, "marketBuySlippageBps", r.marketBuySlippageBps()).append('}');
        }
        b.append("],");
        key(b, "limits").append('{');
        num(b, "limitsVersion", s.limitsVersion()).append(',');
        num(b, "requestTtlMs", s.requestTtlMs()).append(',');
        num(b, "requestPerUserCap", s.requestPerUserCap()).append(',');
        num(b, "orderEventRingCapacity", s.orderEventRingCapacity()).append("},");
        if (!s.sources().isEmpty()) {
            key(b, "meBindings").append('[');
            for (int i = 0; i < s.sources().size(); i++) {
                final var source = s.sources().get(i);
                b.append(i == 0 ? "{" : ",{");
                num(b, "meEpoch", source.meEpoch()).append(',');
                num(b, "boundMeEpoch", source.boundMeEpoch()).append(',');
                num(b, "meConfigVersion", source.meConfigVersion()).append(',');
                num(b, "meBehaviorVersion", source.meBehaviorVersion()).append(',');
                num(b, "meLedgerCapacity", source.meLedgerCapacity()).append(',');
                num(b, "meMaxWireVersion", source.meMaxWireVersion()).append('}');
            }
            b.append("],");
        }
        final ConfigStatus.MeBinding me = s.meBinding();
        if (me == null) {
            key(b, "meBinding").append("null");
        } else {
            key(b, "meBinding").append('{');
            num(b, "boundMeEpoch", me.boundMeEpoch()).append(',');
            num(b, "meConfigVersion", me.meConfigVersion()).append(',');
            num(b, "meBehaviorVersion", me.meBehaviorVersion()).append(',');
            num(b, "meLedgerCapacity", me.meLedgerCapacity()).append(',');
            num(b, "meMaxWireVersion", me.meMaxWireVersion()).append('}');
        }
        b.append('}');
        return b.toString();
    }

    /** {@code value} as a JSON number when it is exact in a double, else as a string. */
    static String integer(final long value) {
        final String digits = Long.toString(value);
        return value >= -MAX_EXACT && value <= MAX_EXACT ? digits : '"' + digits + '"';
    }

    private static StringBuilder key(final StringBuilder b, final String key) {
        return quote(b, key).append(':');
    }

    private static StringBuilder num(final StringBuilder b, final String key, final long value) {
        return key(b, key).append(integer(value));
    }

    private static StringBuilder nullable(final StringBuilder b, final String key, final Long value) {
        return value == null ? key(b, key).append("null") : num(b, key, value);
    }

    private static StringBuilder str(final StringBuilder b, final String key, final String value) {
        return quote(key(b, key), value == null ? "" : value);
    }

    private static StringBuilder quote(final StringBuilder b, final String s) {
        b.append('"');
        for (int i = 0; i < s.length(); i++) {
            final char c = s.charAt(i);
            if (c == '"' || c == '\\') {
                b.append('\\').append(c);
            } else if (c < 0x20 || c == 0x7F) {
                b.append(String.format("\\u%04x", (int) c));
            } else {
                b.append(c);
            }
        }
        return b.append('"');
    }
}
