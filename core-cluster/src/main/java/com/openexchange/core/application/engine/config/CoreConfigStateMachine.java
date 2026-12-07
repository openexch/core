// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.config;

import com.openexchange.cluster.WireCeiling;
import com.openexchange.core.domain.Asset;
import com.openexchange.core.domain.Market;
import com.openexchange.core.domain.commands.CoreConfigCommand;
import com.openexchange.core.domain.commands.CoreConfigCommand.AssetDef;
import com.openexchange.core.domain.commands.CoreConfigCommand.MarketDef;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;

import java.util.Arrays;
import java.util.Comparator;

/**
 * The replicated CoreConfig record and the behaviour version. Every
 * {@link #decide} reads only the command and the recorded state, so all replicas decide alike; the node-local truth
 * (compiled tables, the jar's supported behaviour versions) is only ever compared in {@link #crossCheck}, whose failure
 * stops the node instead of rejecting (as the ME's EngineConfigStateMachine).
 */
public final class CoreConfigStateMachine {

    /**
     * Behaviour versions this jar can run (contract section 4c). Only 4: behaviours 1 to 3 were deleted with the clean
     * genesis of v1.0.0, so no log recorded under them is ever replayed by this build. A later rule change starts at 5.
     */
    public static final int[] SUPPORTED_BEHAVIOR_VERSIONS = {4};
    /**
     * The one behaviour a genesis may record (the ADOPT row). A cluster starts at it and nowhere else; until a CoreConfig
     * is recorded the engine runs no behaviour at all and the demuxer refuses every money and order command.
     */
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
            // before anything is recorded, instead of producing a cluster that can never shadow. A genesis records
            // behaviour 4 directly; any other behaviour at ADOPT is refused.
            return c.behaviorVersion == GENESIS_BEHAVIOR_VERSION && c.genesisId > 0 ? Decision.ADOPT : Decision.INVALID;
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
        if (recorded.markets.length != Market.ALL.length) {
            return "declared " + recorded.markets.length + " markets, compiled " + Market.ALL.length;
        }
        for (final Market m : Market.ALL) {
            final MarketDef d = market(m.marketId());
            if (d == null || !d.symbol().equals(m.symbol()) || d.baseAssetId() != m.baseAsset().id()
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
        if (c.behaviorVersion != GENESIS_BEHAVIOR_VERSION) {
            return "ADOPT at behaviour " + c.behaviorVersion + ": this build adopts only behaviour " + GENESIS_BEHAVIOR_VERSION
                    + " (a genesis records it directly; behaviours 1 to 3 do not exist)";
        }
        if (c.genesisId <= 0) {
            return "ADOPT with genesisId " + c.genesisId + ": a genesis records only [1, 2^63 - 1]";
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
        final java.util.Set<Integer> assetIds = new java.util.HashSet<>();
        for (final AssetDef a : c.assets) {
            if (!assetIds.add(a.assetId())) {
                return "duplicate assetId " + a.assetId();
            }
            if (!printable(a.code(), MAX_CODE)) {
                return "asset code " + a.code();
            }
            if (a.scale() != SCALE) {
                return "asset scale " + a.scale();
            }
        }
        final java.util.Set<Integer> marketIds = new java.util.HashSet<>();
        for (final MarketDef m : c.markets) {
            if (m.marketId() <= 0 || !marketIds.add(m.marketId())) {
                return "marketId " + m.marketId();
            }
            // The order engine, its risk rows and the per-user positions hold markets 1..Market.MAX_ID only; a higher id
            // would be recorded here and refused as UNKNOWN_MARKET there.
            if (m.marketId() > Market.MAX_ID) {
                return "marketId " + m.marketId() + " above " + Market.MAX_ID + ": the core runs markets 1 to "
                        + Market.MAX_ID + " (Market.MAX_ID)";
            }
            if (!printable(m.symbol(), MAX_SYMBOL)) {
                return "symbol " + m.symbol();
            }
            if (m.baseAssetId() == m.quoteAssetId() || !assetIds.contains(m.baseAssetId()) || !assetIds.contains(m.quoteAssetId())) {
                return "market " + m.marketId() + " assets";
            }
            if (m.tickSize() <= 0 || m.minPrice() <= 0 || m.minPrice() >= m.maxPrice() || m.lotSize() < 0
                    || m.minPrice() % m.tickSize() != 0 || m.maxPrice() % m.tickSize() != 0) {
                return "market " + m.marketId() + " tick/band/lot";
            }
        }
        return null;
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
