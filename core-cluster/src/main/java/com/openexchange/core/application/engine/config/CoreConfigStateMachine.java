// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.config;

import com.openexchange.cluster.MemberCompat;
import com.openexchange.cluster.WireCeiling;
import com.openexchange.core.domain.Account;
import com.openexchange.core.domain.Asset;
import com.openexchange.core.domain.Market;
import com.openexchange.core.domain.commands.CoreConfigCommand;
import com.openexchange.core.domain.commands.CoreConfigCommand.AssetDef;
import com.openexchange.core.domain.commands.CoreConfigCommand.MarketDef;

import java.util.Arrays;
import java.util.Comparator;

/**
 * The replicated CoreConfig record, the behaviour version and the member version of the leadership term.
 *
 * <p><b>A switch or a wire ceiling this build may not know.</b> Two builds one level apart apply the same log, so a
 * decision may not depend on the build alone. The log says which build leads each term
 * ({@link #leadershipTerm}, replicated and in the snapshot), and {@link #decide} judges by it: a build that knows the
 * step accepts it only in a term whose leader's level is at least the one that brought it; a build that does not know
 * it refuses when the term's level is not above its own (then nobody accepts) and otherwise answers
 * {@link Decision#INCOMPATIBLE}, on which the node stops before anything changes.</p>
 *
 * <p>A behaviour is recorded only under a ceiling that covers the money wire version it writes, at the genesis and at a
 * switch alike; a build that knows the behaviour refuses any other command.</p>
 */
public final class CoreConfigStateMachine {

    /** The behaviour that takes every identity from the replicated catalog; the oldest one there is. */
    public static final int CATALOG_BEHAVIOR_VERSION = 5;

    // The complete report (75 + 103 bytes/market + 13 bytes/asset) fits a single 8 KiB frame at both limits.
    public static final int MAX_MARKETS = 64;
    public static final int MAX_ASSETS = Account.MAX_ASSETS;

    /** The lowest wire ceiling a config may record: the jar floor. A lower one would drop every frame the floor admits. */
    public static final int MIN_MAX_WIRE_VERSION = 15;
    /** {@link #termLogPosition()} before the first term event. */
    public static final long NO_TERM_EVENT = -1L;
    public static final int SCALE = 8;
    private static final int MAX_SYMBOL = 16;
    private static final int MAX_CODE = 8;

    /** The outcome of one CoreConfig against the recorded state. */
    public enum Decision {
        INVALID, ADOPT, DUPLICATE, STALE, ACCEPT, SWITCH,
        /** This build does not know the step and a newer build leads the term: it cannot judge, the node stops. */
        INCOMPATIBLE
    }

    private BehaviourTable table = BehaviourTable.CURRENT;
    /** The Aeron app version of the build that leads the current term, as its term event carries it; 0 before one. */
    private int termAppVersion;
    /** The log position of the last applied term event. */
    private long termLogPosition = NO_TERM_EVENT;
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

    /** Dense storage widths; before a CoreConfig, the fixed widths of an empty ledger. */
    public int marketSlots() {
        return recorded != null ? recorded.markets.length + 1 : Market.MAX_ID + 1;
    }

    public int assetCount() {
        return recorded != null ? recorded.assets.length : Asset.count();
    }

    public boolean validAsset(final int assetId) {
        return assetId >= 0 && assetId < assetCount();
    }

    /** The recorded market row, or null (no config, or an unknown market). */
    public MarketDef market(final int marketId) {
        return marketId >= 0 && marketId < byMarketId.length ? byMarketId[marketId] : null;
    }

    /** Test seam: stand in for another build (its rows and its member level). */
    void useTable(final BehaviourTable other) {
        this.table = other;
    }

    /** What this build runs. */
    public BehaviourTable table() {
        return table;
    }

    /** The versions every frame and record is written in now: the recorded behaviour's, before a config the oldest one's. */
    public BehaviourTable.Row versions() {
        return table.row(behaviorVersion());
    }

    public int supportedMaxWireVersion() {
        return table.maxWire();
    }

    // ---------------------------------------------------------------- the build that leads the term

    /**
     * A term event of the log; {@code appVersion} is the leader's member version. A reader restored from an image can be
     * handed a term event the image already holds: one at or below the last applied position changes nothing.
     *
     * @return true when the event was new
     */
    public boolean leadershipTerm(final long logPosition, final int appVersion) {
        if (logPosition <= termLogPosition) {
            return false;
        }
        termLogPosition = logPosition;
        termAppVersion = appVersion;
        return true;
    }

    /** Restore: the values of the image. */
    public void restoreLeadershipTerm(final long logPosition, final int appVersion) {
        if (logPosition < NO_TERM_EVENT || (logPosition == NO_TERM_EVENT && appVersion != 0)) {
            throw new IllegalStateException("balance snapshot LEADERSHIP_TERM: position " + logPosition
                    + " with app version " + appVersion);
        }
        termLogPosition = logPosition;
        termAppVersion = appVersion;
    }

    /** The leader's member version of the current term as Aeron carries it; 0 before the first term event. */
    public int termAppVersion() {
        return termAppVersion;
    }

    /** The log position of the last applied term event, {@link #NO_TERM_EVENT} before one. */
    public long termLogPosition() {
        return termLogPosition;
    }

    public int termLevel() {
        return MemberCompat.fromAppVersion(termAppVersion).level();
    }

    private boolean knows(final CoreConfigCommand c) {
        return table.runs(c.behaviorVersion) && c.maxWireVersion <= table.maxWire();
    }

    /** The core never writes a money wire version it refuses to receive; {@code c}'s behaviour is known to this build. */
    private boolean ceilingCovers(final CoreConfigCommand c) {
        return table.row(c.behaviorVersion).moneyEgress() <= c.maxWireVersion;
    }

    private String aboveCeiling(final CoreConfigCommand c) {
        return "behaviour " + c.behaviorVersion + " writes money wire " + table.row(c.behaviorVersion).moneyEgress()
                + ", above its maxWireVersion " + c.maxWireVersion;
    }

    /** The member level that brought everything {@code c} asks for; {@code c} is known to this build. */
    private int neededLevel(final CoreConfigCommand c) {
        return Math.max(table.row(c.behaviorVersion).sinceLevel(), table.wireSinceLevel(c.maxWireVersion));
    }

    /**
     * {@code accepted} when every member of this term can follow {@code c} and the ceiling it leaves covers the versions
     * its behaviour writes; else the refusal or the stop of the class comment. Called for a step this state would take, after every rule that all builds share.
     */
    private Decision judgeByTerm(final CoreConfigCommand c, final Decision accepted) {
        if (!knows(c)) {
            return termLevel() > table.memberLevel() ? Decision.INCOMPATIBLE : Decision.INVALID;
        }
        return termLevel() >= neededLevel(c) && ceilingCovers(c) ? accepted : Decision.INVALID;
    }

    /** The log text when {@link #decide} refuses or stops at the rule of the term's build, else null. */
    public String termReason(final CoreConfigCommand c) {
        if (invalidReason(c) != null) {
            return null;
        }
        final String asked = "behaviour " + c.behaviorVersion + " at money wire " + c.maxWireVersion;
        final String term = "; the term's leader is " + MemberCompat.fromAppVersion(termAppVersion)
                + ", this build is level " + table.memberLevel();
        if (!knows(c)) {
            return asked + " is not known to this build (it runs " + Arrays.toString(table.behaviours()) + " up to wire "
                    + table.maxWire() + ")" + term;
        }
        if (termLevel() < neededLevel(c)) {
            return asked + " needs level " + neededLevel(c) + term;
        }
        return ceilingCovers(c) ? null : aboveCeiling(c);
    }

    /** The recorded wire ceiling, 0 when nothing is recorded (ingress then takes the generation's lowest version only). */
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
            // before anything is recorded.
            return genesisInvalidReason(c) == null ? judgeByTerm(c, Decision.ADOPT) : Decision.INVALID;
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
            return Decision.INVALID; // a CoreConfig never changes the tables; AddMarket appends to them
        }
        // The wire ceiling only rises. ACCEPT and SWITCH below both install the incoming ceiling, so a raise rides
        // either of them.
        // One step at a time, the ceiling and the behaviour alike: a jump is refused by every build.
        if (WireCeiling.lowers(c.maxWireVersion, recorded.maxWireVersion) || c.maxWireVersion > recorded.maxWireVersion + 1) {
            return Decision.INVALID;
        }
        if (c.behaviorVersion == recorded.behaviorVersion) {
            return c.maxWireVersion == recorded.maxWireVersion ? Decision.ACCEPT : judgeByTerm(c, Decision.ACCEPT);
        }
        return c.behaviorVersion == recorded.behaviorVersion + 1 ? judgeByTerm(c, Decision.SWITCH) : Decision.INVALID;
    }

    /** Apply a decision taken by {@link #decide}; returns the recorded configVersion afterwards. */
    public long apply(final Decision d, final CoreConfigCommand c) {
        switch (d) {
            case ADOPT: adoptedCount++; install(c); break;
            case ACCEPT: acceptedCount++; install(c); break;
            case SWITCH: acceptedCount++; switchCount++; install(c); break;
            case DUPLICATE: duplicateCount++; break;
            case STALE: staleCount++; break;
            case INCOMPATIBLE: throw new IllegalStateException("a step this build cannot judge is never applied");
            default: rejectCount++; break;
        }
        return recorded == null ? 0L : recorded.configVersion;
    }

    /** Install the recorded config with the rows of an accepted AddMarket appended and its configVersion raised by one. */
    public long appendMarket(final CoreConfigCommand catalog) {
        if (recorded == null || catalog.configVersion != recorded.configVersion + 1
                || catalog.markets.length != recorded.markets.length + 1) {
            throw new IllegalStateException("not one market after the recorded catalog: " + catalog);
        }
        install(catalog);
        return recorded.configVersion;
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
        if (config.genesisId <= 0) {
            throw new IllegalStateException("balance snapshot CORE_CONFIG: invalid genesisId");
        }
        final String priceError = catalogPriceError(config);
        if (priceError != null) {
            throw new IllegalStateException("balance snapshot CORE_CONFIG: " + priceError);
        }
        install(config);
    }

    /**
     * What a restart cannot fix: this build does not run the recorded behaviour, or decodes less than the recorded wire
     * ceiling, or the recorded behaviour writes a version above that ceiling (no decision records that). The node stops with exit 78 on it. Null when it holds (or nothing is recorded).
     */
    public String crossCheck() {
        if (recorded == null) {
            return null;
        }
        if (!table.runs(recorded.behaviorVersion)) {
            return "behaviorVersion " + recorded.behaviorVersion + " is not supported by this jar "
                    + Arrays.toString(table.behaviours());
        }
        if (!ceilingCovers(recorded)) {
            return "recorded " + aboveCeiling(recorded);
        }
        // A jar that decodes less than the recorded ceiling cannot follow the log
        return WireCeiling.jarBelow(recorded.maxWireVersion, table.maxWire(), "money-schema");
    }

    /**
     * The log text when {@link #decide} refuses {@code c} at the ceiling row (a lowered ceiling or a jump), else null. It
     * repeats the rows before that one, so it names the ceiling only when the ceiling is what refused the command.
     * For the log only; {@link #decide} takes the decision.
     */
    public String ceilingLoweredReason(final CoreConfigCommand c) {
        if (recorded != null && invalidReason(c) == null && c.genesisId == recorded.genesisId
                && c.configVersion > recorded.configVersion && tablesEqual(c, recorded)
                && c.maxWireVersion != recorded.maxWireVersion) {
            if (WireCeiling.lowers(c.maxWireVersion, recorded.maxWireVersion)) {
                return "maxWireVersion " + c.maxWireVersion + " below the recorded " + recorded.maxWireVersion
                        + " (the ceiling only rises)";
            }
            if (c.maxWireVersion > recorded.maxWireVersion + 1) {
                return "maxWireVersion " + c.maxWireVersion + " is more than one above the recorded "
                        + recorded.maxWireVersion + " (the ceiling rises by one)";
            }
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
        final String priceError = catalogPriceError(c);
        if (priceError != null) {
            return priceError;
        }
        if (c.genesisId <= 0) {
            return "ADOPT with genesisId " + c.genesisId + ": a genesis records only [1, 2^63 - 1]";
        }
        return null;
    }

    /** Validate an entire proposed catalog without taking a genesis decision or changing recorded state. */
    public static String catalogError(final CoreConfigCommand c) {
        final String invalid = invalidReason(c);
        return invalid != null ? invalid : catalogPriceError(c);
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
        if (c.configVersion < 1) {
            return "configVersion must be >= 1";
        }
        if (c.behaviorVersion < CATALOG_BEHAVIOR_VERSION) {
            return "behaviour " + c.behaviorVersion + " does not exist: the oldest is " + CATALOG_BEHAVIOR_VERSION;
        }
        final String wire = WireCeiling.invalidReason(c.maxWireVersion, MIN_MAX_WIRE_VERSION);
        if (wire != null) {
            return wire;
        }
        if (c.assets.length < 2 || c.assets.length > MAX_ASSETS) {
            return "catalog declares " + c.assets.length + " assets, expected 2.." + MAX_ASSETS;
        }
        if (c.markets.length < 1 || c.markets.length > MAX_MARKETS) {
            return "catalog declares " + c.markets.length + " markets, expected 1.." + MAX_MARKETS;
        }
        final String[] codes = new String[c.assets.length];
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
            if (a.assetId() < 0 || a.assetId() >= codes.length) {
                return "assetId " + a.assetId() + " outside dense range 0.." + (codes.length - 1);
            }
            if (!a.code().matches("[A-Z0-9]+") || !uniqueCodes.add(a.code())) {
                return "invalid or duplicate asset code " + a.code();
            }
            codes[a.assetId()] = a.code();
            if (a.scale() != SCALE) {
                return "asset scale " + a.scale();
            }
        }
        final java.util.Set<Integer> marketIds = new java.util.HashSet<>();
        for (final MarketDef m : c.markets) {
            if (m.marketId() <= 0 || !marketIds.add(m.marketId())) {
                return "marketId " + m.marketId();
            }
            if (m.marketId() > c.markets.length) {
                return "marketId " + m.marketId() + " outside dense range 1.." + c.markets.length;
            }
            if (!printable(m.symbol(), MAX_SYMBOL)) {
                return "symbol " + m.symbol();
            }
            if (m.baseAssetId() == m.quoteAssetId() || !assetIds.contains(m.baseAssetId()) || !assetIds.contains(m.quoteAssetId())) {
                return "market " + m.marketId() + " assets";
            }
            if (!symbols.add(m.symbol())
                    || !m.symbol().equals(codes[m.baseAssetId()] + "-" + codes[m.quoteAssetId()])) {
                return "duplicate symbol or symbol does not match base and quote: " + m.symbol();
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
