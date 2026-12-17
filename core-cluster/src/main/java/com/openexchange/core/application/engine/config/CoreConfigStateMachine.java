// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.config;

import com.openexchange.cluster.WireCeiling;
import com.openexchange.core.domain.Asset;
import com.openexchange.core.domain.Market;
import com.openexchange.core.domain.commands.CoreConfigCommand;
import com.openexchange.core.domain.commands.CoreConfigCommand.AssetDef;
import com.openexchange.core.domain.commands.CoreConfigCommand.MarketDef;
import com.openexchange.core.infrastructure.routed.MessageHeaderDecoder;

import java.util.Arrays;
import java.util.Comparator;

/**
 * The replicated CoreConfig record and the behaviour version. Every
 * {@link #decide} reads only the command and the recorded state, so all replicas decide alike; the node-local truth
 * (compiled tables, the jar's supported behaviour versions) is only ever compared in {@link #crossCheck}, whose failure
 * stops the node instead of rejecting (as the ME's EngineConfigStateMachine).
 */
public final class CoreConfigStateMachine {

    /** Behaviour 4 keeps its compiled identities. Behaviour 5 takes its identities from the replicated catalog. */
    public static final int CATALOG_BEHAVIOR_VERSION = 5;
    public static final int ROUTED_BEHAVIOR_VERSION = 6;
    public static final int[] SUPPORTED_BEHAVIOR_VERSIONS = {4, CATALOG_BEHAVIOR_VERSION, ROUTED_BEHAVIOR_VERSION};

    // The complete report (75 + 110 bytes/market + 13 bytes/asset) fits a single 8 KiB frame at both limits.
    public static final int MAX_MARKETS = 64;
    public static final int MAX_ASSETS = 64;

    /** The original genesis behaviour also fixes the empty pre-genesis snapshot layout. */
    public static final long GENESIS_BEHAVIOR_VERSION = 4L;
    /** The highest money-schema version this jar decodes; a recorded ceiling above it stops this node. */
    public static final int SUPPORTED_MAX_WIRE_VERSION = MessageHeaderDecoder.SCHEMA_VERSION;
    /**
     * The lowest wire ceiling a config may record: the jar floor (money schema 12). A lower ceiling would drop every
     * frame the floor admits.
     */
    public static final int MIN_MAX_WIRE_VERSION = 12;
    public static final int SCALE = 8;
    private static final int MAX_SYMBOL = 16;
    private static final int MAX_CODE = 8;

    /** The outcome of one CoreConfig against the recorded state. */
    public enum Decision { INVALID, ADOPT, DUPLICATE, STALE, ACCEPT, SWITCH }

    private int[] supported = SUPPORTED_BEHAVIOR_VERSIONS.clone();
    private int supportedMaxWire = SUPPORTED_MAX_WIRE_VERSION;
    private CoreConfigCommand recorded;
    private MarketDef[] byMarketId = new MarketDef[0];

    private long adoptedCount;
    private long acceptedCount;
    private long duplicateCount;
    private long staleCount;
    private long rejectCount;
    private long switchCount;

    /** The recorded config, or null when none was accepted yet. */
    public CoreConfigCommand recorded() {
        return recorded;
    }

    /** The recorded behaviour, 0 when nothing is recorded (no behaviour runs then: see {@link #configured}). */
    public long behaviorVersion() {
        return recorded == null ? 0L : recorded.behaviorVersion;
    }

    /** True once a CoreConfig is recorded; before that every money and order command is refused. */
    public boolean configured() {
        return recorded != null;
    }

    public boolean routed() {
        return behaviorVersion() == ROUTED_BEHAVIOR_VERSION;
    }

    /** Dense storage widths. Pre-genesis snapshots and behaviour 4 always use the original widths. */
    public int marketSlots() {
        return behaviorVersion() >= CATALOG_BEHAVIOR_VERSION ? recorded.markets.length + 1 : Market.MAX_ID + 1;
    }

    public int assetCount() {
        return behaviorVersion() >= CATALOG_BEHAVIOR_VERSION ? recorded.assets.length : Asset.count();
    }

    public boolean validAsset(final int assetId) {
        return assetId >= 0 && assetId < assetCount();
    }

    /** The recorded market row, or null (no config, or an unknown market). */
    public MarketDef market(final int marketId) {
        return marketId >= 0 && marketId < byMarketId.length ? byMarketId[marketId] : null;
    }

    /** Test seam: the jar's supported set (contract section 4c). */
    public void setSupportedBehaviorVersions(final int... versions) {
        this.supported = versions.clone();
    }

    public int[] supportedBehaviorVersions() {
        return supported.clone();
    }

    /** Test seam: the highest money-schema version this jar decodes, standing in for a later or earlier jar. */
    public void setSupportedMaxWireVersion(final int version) {
        this.supportedMaxWire = version;
    }

    public int supportedMaxWireVersion() {
        return supportedMaxWire;
    }

    /** The recorded wire ceiling, 0 when nothing is recorded (the ceiling rule is then off). */
    public long recordedMaxWireVersion() {
        return recorded == null ? 0L : recorded.maxWireVersion;
    }

    /** The decision for {@code c}, without mutating anything. */
    public Decision decide(final CoreConfigCommand c) {
        if (invalidReason(c) != null) {
            return Decision.INVALID;
        }
        if (recorded == null) {
            // Amendment A7: the nonce becomes the shadow identity (H10, alias g<genesisId>) and the replica's
            // genesis, so ADOPT records only [1, 2^63 - 1]; 0 or a negative draw is refused here,
            // before anything is recorded. As for EngineConfig, every member at genesis must run the same capable jar.
            return genesisInvalidReason(c) == null ? Decision.ADOPT : Decision.INVALID;
        }
        // row 2b: a genesisId other than the recorded one is a re-genesis attempt
        if (c.genesisId != recorded.genesisId) {
            return Decision.INVALID;
        }
        if (c.configVersion == recorded.configVersion && c.behaviorVersion == recorded.behaviorVersion && tablesEqual(c, recorded)
                && c.maxWireVersion == recorded.maxWireVersion) {
            return Decision.DUPLICATE;
        }
        if (c.configVersion <= recorded.configVersion) {
            return Decision.STALE;
        }
        if (!tablesEqual(c, recorded)) {
            return Decision.INVALID; // runtime market/asset change is not supported (contract 3 row 5)
        }
        // The wire ceiling only rises. ACCEPT and SWITCH below both install the incoming ceiling, so a raise rides
        // either of them.
        if (WireCeiling.lowers(c.maxWireVersion, recorded.maxWireVersion)) {
            return Decision.INVALID;
        }
        if (c.behaviorVersion == recorded.behaviorVersion) {
            return Decision.ACCEPT;
        }
        // The mechanism stays for a later rule change: one step up is a SWITCH, decided alike by every jar (a jar that
        // does not run the new behaviour stops on the cross-check, exit 78, instead of deciding differently). A step
        // down or a jump is refused.
        return c.behaviorVersion == recorded.behaviorVersion + 1 ? Decision.SWITCH : Decision.INVALID;
    }

    /** Apply a decision taken by {@link #decide}; returns the recorded configVersion afterwards. */
    public long apply(final Decision d, final CoreConfigCommand c) {
        switch (d) {
            case ADOPT: adoptedCount++; install(c); break;
            case ACCEPT: acceptedCount++; install(c); break;
            case SWITCH: acceptedCount++; switchCount++; install(c); break;
            case DUPLICATE: duplicateCount++; break;
            case STALE: staleCount++; break;
            default: rejectCount++; break;
        }
        return recorded == null ? 0L : recorded.configVersion;
    }

    /**
     * Restore (section 8): install the recorded config without decisions; the caller then cross-checks. An image whose
     * config fails the structural rule is refused before anything is installed (a corrupt marketId never sizes a table).
     */
    public void restore(final CoreConfigCommand config) {
        final String invalid = invalidReason(config);
        if (invalid != null) {
            throw new IllegalStateException("balance snapshot CORE_CONFIG: " + invalid);
        }
        if (config.behaviorVersion >= CATALOG_BEHAVIOR_VERSION) {
            if (config.genesisId <= 0) {
                throw new IllegalStateException("balance snapshot CORE_CONFIG: invalid genesisId");
            }
            // Only a same-table switch can carry a behaviour-4 band or a disabled lot into a v10 image.
            final String priceError = catalogPriceError(config);
            if (priceError != null && (config.behaviorVersion == ROUTED_BEHAVIOR_VERSION || legacyMismatch(config) != null)) {
                throw new IllegalStateException("balance snapshot CORE_CONFIG: " + priceError);
            }
        }
        install(config);
    }

    /**
     * The part of {@link #crossCheck} a restart cannot fix (S4 R-A6): the jar does not run the recorded behaviour, or
     * decodes less than the recorded wire ceiling. The node stops with exit 78 on it. Null when it holds (or nothing is
     * recorded).
     */
    public String crossCheckIncompatible() {
        if (recorded == null) {
            return null;
        }
        if (Arrays.stream(supported).noneMatch(v -> v == recorded.behaviorVersion)) {
            return "behaviorVersion " + recorded.behaviorVersion + " is not supported by this jar " + Arrays.toString(supported);
        }
        // A jar that decodes less than the recorded ceiling cannot follow the log
        return WireCeiling.jarBelow(recorded.maxWireVersion, supportedMaxWire, "money-schema");
    }

    /**
     * Node-local cross-check (section 4) against the compiled tables and this jar's supported behaviour versions.
     * Null when it holds (or nothing is recorded), else the reason naming both sides.
     */
    public String crossCheck() {
        if (recorded == null) {
            return null;
        }
        final String incompatible = crossCheckIncompatible();
        if (incompatible != null) {
            return incompatible;
        }
        return recorded.behaviorVersion >= CATALOG_BEHAVIOR_VERSION ? null : legacyMismatch(recorded);
    }

    private static String legacyMismatch(final CoreConfigCommand recorded) {
        if (recorded.markets.length != Market.ALL.length) {
            return "declared " + recorded.markets.length + " markets, compiled " + Market.ALL.length;
        }
        final MarketDef[] declared = sortedMarkets(recorded.markets);
        for (final Market m : Market.ALL) {
            final MarketDef d = declared[m.marketId() - 1];
            if (d.marketId() != m.marketId() || !d.symbol().equals(m.symbol()) || d.baseAssetId() != m.baseAsset().id()
                    || d.quoteAssetId() != m.quoteAsset().id()) {
                return "market " + m.marketId() + " declared " + d + " compiled " + m;
            }
        }
        final Asset[] compiled = Asset.values();
        if (recorded.assets.length != compiled.length) {
            return "declared " + recorded.assets.length + " assets, compiled " + compiled.length;
        }
        for (final AssetDef a : recorded.assets) {
            if (a.assetId() < 0 || a.assetId() >= compiled.length || !compiled[a.assetId()].name().equals(a.code())
                    || a.scale() != SCALE) {
                return "asset " + a + " differs from the compiled " + Arrays.toString(compiled);
            }
        }
        return null;
    }

    /**
     * The log text when {@link #decide} refuses {@code c} at the ceiling row (a lowered ceiling), else null. It
     * repeats the rows before that one, so it names the ceiling only when the ceiling is what refused the command.
     * For the log only; {@link #decide} takes the decision.
     */
    public String ceilingLoweredReason(final CoreConfigCommand c) {
        if (recorded != null && invalidReason(c) == null && c.genesisId == recorded.genesisId
                && c.configVersion > recorded.configVersion && tablesEqual(c, recorded)
                && WireCeiling.lowers(c.maxWireVersion, recorded.maxWireVersion)) {
            return "maxWireVersion " + c.maxWireVersion + " below the recorded " + recorded.maxWireVersion
                    + " (the ceiling only rises)";
        }
        return null;
    }

    /**
     * The log text when {@link #decide} refuses {@code c} as a genesis (nothing recorded yet, structurally valid) because
     * of its behaviour or its genesisId, else null. For the log only; {@link #decide} takes the decision.
     */
    public String adoptRefusedReason(final CoreConfigCommand c) {
        if (recorded != null || invalidReason(c) != null) {
            return null;
        }
        return genesisInvalidReason(c);
    }

    private static String genesisInvalidReason(final CoreConfigCommand c) {
        if (c.behaviorVersion == CATALOG_BEHAVIOR_VERSION || c.behaviorVersion == ROUTED_BEHAVIOR_VERSION) {
            if (c.behaviorVersion == CATALOG_BEHAVIOR_VERSION && c.maxWireVersion > 12) {
                return "ADOPT above the behaviour 5 money wire version 12";
            }
            final String priceError = catalogPriceError(c);
            if (priceError != null) {
                return priceError;
            }
        } else if (c.behaviorVersion != GENESIS_BEHAVIOR_VERSION) {
            return "ADOPT at behaviour " + c.behaviorVersion + ": this build adopts only behaviour 4, 5 or 6";
        }
        if (c.genesisId <= 0) {
            return "ADOPT with genesisId " + c.genesisId + ": a genesis records only [1, 2^63 - 1]";
        }
        return null;
    }

    private static String catalogPriceError(final CoreConfigCommand c) {
        for (final MarketDef m : c.markets) {
            if (m.lotSize() <= 0) {
                return "market " + m.marketId() + " requires a positive lot";
            }
            if ((m.maxPrice() - m.minPrice()) / m.tickSize() >= Integer.MAX_VALUE) {
                return "market " + m.marketId() + " exceeds the matching engine price level limit";
            }
        }
        return null;
    }

    /** Section 3 row 1: structural validity, or null. */
    public static String invalidReason(final CoreConfigCommand c) {
        if (c.configVersion < 1 || c.behaviorVersion < 1) {
            return "configVersion and behaviorVersion must be >= 1";
        }
        final String wire = WireCeiling.invalidReason(c.maxWireVersion, MIN_MAX_WIRE_VERSION);
        if (wire != null) {
            return wire;
        }
        final boolean catalog = c.behaviorVersion >= CATALOG_BEHAVIOR_VERSION;
        if (catalog && (c.assets.length < 2 || c.assets.length > MAX_ASSETS)) {
            return "catalog declares " + c.assets.length + " assets, expected 2.." + MAX_ASSETS;
        }
        if (catalog && (c.markets.length < 1 || c.markets.length > MAX_MARKETS)) {
            return "catalog declares " + c.markets.length + " markets, expected 1.." + MAX_MARKETS;
        }
        final String[] codes = catalog ? new String[c.assets.length] : null;
        final java.util.Set<String> uniqueCodes = new java.util.HashSet<>();
        final java.util.Set<String> symbols = new java.util.HashSet<>();
        final java.util.Set<Integer> assetIds = new java.util.HashSet<>();
        for (final AssetDef a : c.assets) {
            if (!assetIds.add(a.assetId())) {
                return "duplicate assetId " + a.assetId();
            }
            if (!printable(a.code(), MAX_CODE)) {
                return "asset code " + a.code();
            }
            if (catalog) {
                if (a.assetId() < 0 || a.assetId() >= codes.length) {
                    return "assetId " + a.assetId() + " outside dense range 0.." + (codes.length - 1);
                }
                if (!a.code().matches("[A-Z0-9]+") || !uniqueCodes.add(a.code())) {
                    return "invalid or duplicate asset code " + a.code();
                }
                codes[a.assetId()] = a.code();
            }
            if (a.scale() != SCALE) {
                return "asset scale " + a.scale();
            }
        }
        final boolean routed = c.behaviorVersion == ROUTED_BEHAVIOR_VERSION;
        if (routed && c.maxWireVersion != 13) {
            return "routed genesis requires money wire 13";
        }
        long firstEpoch = 0L;
        boolean multiple = false;
        final java.util.Set<Integer> marketIds = new java.util.HashSet<>();
        for (final MarketDef m : c.markets) {
            if (m.marketId() <= 0 || !marketIds.add(m.marketId())) {
                return "marketId " + m.marketId();
            }
            if (routed) {
                if (m.meEpoch() <= 0 || m.meEpoch() == c.genesisId) {
                    return "market " + m.marketId() + " requires an independent positive ME epoch";
                }
                if (firstEpoch == 0) {
                    firstEpoch = m.meEpoch();
                }
                multiple |= firstEpoch != m.meEpoch();
            } else if (m.meEpoch() != 0) {
                return "ME routing requires behaviour 6";
            }
            if (catalog && m.marketId() > c.markets.length) {
                return "marketId " + m.marketId() + " outside dense range 1.." + c.markets.length;
            }
            if (!catalog && m.marketId() > Market.MAX_ID) {
                return "marketId " + m.marketId() + " above " + Market.MAX_ID + ": the core runs markets 1 to "
                        + Market.MAX_ID + " (Market.MAX_ID)";
            }
            if (!printable(m.symbol(), MAX_SYMBOL)) {
                return "symbol " + m.symbol();
            }
            if (m.baseAssetId() == m.quoteAssetId() || !assetIds.contains(m.baseAssetId()) || !assetIds.contains(m.quoteAssetId())) {
                return "market " + m.marketId() + " assets";
            }
            if (catalog && (!symbols.add(m.symbol())
                    || !m.symbol().equals(codes[m.baseAssetId()] + "-" + codes[m.quoteAssetId()]))) {
                return "duplicate symbol or symbol does not match base and quote: " + m.symbol();
            }
            if (m.tickSize() <= 0 || m.minPrice() <= 0 || m.minPrice() >= m.maxPrice() || m.lotSize() < 0
                    || m.minPrice() % m.tickSize() != 0 || m.maxPrice() % m.tickSize() != 0) {
                return "market " + m.marketId() + " tick/band/lot";
            }
        }
        return routed && !multiple ? "routed genesis requires at least two match clusters" : null;
    }

    private static boolean printable(final String s, final int max) {
        if (s == null || s.isEmpty() || s.length() > max) {
            return false;
        }
        for (int i = 0; i < s.length(); i++) {
            final char ch = s.charAt(i);
            if (ch < 0x21 || ch > 0x7E) {
                return false;
            }
        }
        return true;
    }

    private static boolean tablesEqual(final CoreConfigCommand a, final CoreConfigCommand b) {
        return Arrays.equals(sortedMarkets(a.markets), sortedMarkets(b.markets)) && Arrays.equals(sortedAssets(a.assets), sortedAssets(b.assets));
    }

    private static MarketDef[] sortedMarkets(final MarketDef[] in) {
        final MarketDef[] out = in.clone();
        Arrays.sort(out, Comparator.comparingInt(MarketDef::marketId));
        return out;
    }

    private static AssetDef[] sortedAssets(final AssetDef[] in) {
        final AssetDef[] out = in.clone();
        Arrays.sort(out, Comparator.comparingInt(AssetDef::assetId));
        return out;
    }

    /** Record a canonical copy (sorted by id) and index the markets. */
    private void install(final CoreConfigCommand c) {
        final CoreConfigCommand copy = new CoreConfigCommand();
        copy.correlationId = 0L;
        copy.configVersion = c.configVersion;
        copy.behaviorVersion = c.behaviorVersion;
        copy.genesisId = c.genesisId; // Recorded as sent (section 8 layout v2)
        copy.maxWireVersion = c.maxWireVersion; // Recorded as sent; decide refuses a lower one
        copy.markets = sortedMarkets(c.markets);
        copy.assets = sortedAssets(c.assets);
        recorded = copy;
        int max = 0;
        for (final MarketDef m : copy.markets) {
            max = Math.max(max, m.marketId());
        }
        byMarketId = new MarketDef[max + 1];
        for (final MarketDef m : copy.markets) {
            byMarketId[m.marketId()] = m;
        }
    }

    public long adoptedCount() { return adoptedCount; }
    public long acceptedCount() { return acceptedCount; }
    public long duplicateCount() { return duplicateCount; }
    public long staleCount() { return staleCount; }
    public long rejectCount() { return rejectCount; }
    public long switchCount() { return switchCount; }
}
