// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.feed;

import com.openexchange.core.application.engine.config.CoreConfigStateMachine;

import java.util.Arrays;

/**
 * The catalog fixes the membership for a genesis. The sorted epoch array also defines canonical snapshot order.
 * Every bridge lane for one epoch shares one FeedState. All sources share the OMS dispatch sequence and global gate.
 */
public final class MatchFeeds {
    private final FeedState singleton = new FeedState();
    private long[] epochs;
    private volatile FeedState[] sources = {singleton};
    private FeedState[] markets;

    public void install(CoreConfigStateMachine config) {
        if (!config.routed() || routed()) {
            return;
        }
        epochs = Arrays.stream(config.recorded().markets).mapToLong(m -> m.meEpoch()).distinct().sorted().toArray();
        final FeedState[] installed = new FeedState[epochs.length];
        for (int i = 0; i < installed.length; i++) {
            installed[i] = new FeedState(epochs[i]);
        }
        markets = new FeedState[config.marketSlots()];
        for (var market : config.recorded().markets) {
            markets[market.marketId()] = installed[Arrays.binarySearch(epochs, market.meEpoch())];
        }
        sources = installed; // publish only fully initialized tables to metrics readers
    }

    public boolean routed() { return sources.length > 1; }

    /** Bounded to the catalog capacity. Only scalar metrics, never the order store or digest windows. */
    public long sum(java.util.function.ToLongFunction<FeedState> counter) {
        long total = 0;
        for (FeedState f : sources) {
            total += counter.applyAsLong(f);
        }
        return total;
    }

    public long firstLatchReason() {
        for (FeedState f : sources) {
            if (f.latched()) {
                return f.haltReason().code();
            }
        }
        return 0L;
    }
    public FeedState singleton() { return singleton; }
    public int count() { return sources.length; }
    public FeedState at(int i) { return sources[i]; }

    public FeedState source(long epoch) {
        if (!routed()) {
            return singleton;
        }
        int i = Arrays.binarySearch(epochs, epoch);
        return i < 0 ? null : sources[i];
    }

    public FeedState market(int id) {
        if (!routed()) {
            return singleton;
        }
        return id > 0 && id < markets.length ? markets[id] : null;
    }

    public boolean active() {
        for (FeedState source : sources) {
            if (source.boundMeEpoch() == 0 || source.meBehaviorVersion() < 2) {
                return false;
            }
        }
        return true;
    }

    public boolean latched() {
        for (FeedState source : sources) {
            if (source.latched()) {
                return true;
            }
        }
        return false;
    }

    public boolean capacityHigh() {
        for (FeedState source : sources) {
            if (source.capacityHigh()) {
                return true;
            }
        }
        return false;
    }

    public int holders() {
        int bits = 0;
        for (FeedState source : sources) {
            bits |= source.holders();
        }
        return bits;
    }

    public void clearHolders() {
        for (FeedState source : sources) {
            source.clearHolders();
        }
    }

    public void checkRestored(long globalTradeId, boolean suspended, boolean bridgeHalt, boolean capacity) {
        if (!routed()) {
            return;
        }
        long total = 0;
        for (FeedState f : sources) {
            long id = f.sourceTradeId();
            String breach = f.invariantBreach(id);
            String halt = f.haltBreach(f.holders() != 0);
            if (breach != null || halt != null || f.position() < 0 || id < 0 || id > globalTradeId - total
                    || f.ledgerSize() < 0 || f.ledgerSize() > f.meLedgerCapacity()
                    || (f.boundMeEpoch() == 0
                            ? id != 0 || f.position() != 0 || f.capacityHigh()
                            : f.boundMeEpoch() != f.expectedEpoch() || id >= f.lastAppliedJournalSeq()
                            || f.meConfigVersion() < 1 || f.meBehaviorVersion() != 2 || f.meMaxWireVersion() != 13
                            || f.meLedgerCapacity() < 1 || f.meLedgerCapacity() > Integer.MAX_VALUE)) {
                throw new IllegalStateException("invalid restored match source " + f.expectedEpoch()
                        + " (feed=" + breach + ", halt=" + halt + ")");
            }
            total += id;
        }
        if (globalTradeId < 0 || total != globalTradeId || !active() && !suspended
                || bridgeHalt != (holders() != 0) || capacity != capacityHigh()) {
            throw new IllegalStateException("restored sources disagree with the global ledger or gates");
        }
    }
}
