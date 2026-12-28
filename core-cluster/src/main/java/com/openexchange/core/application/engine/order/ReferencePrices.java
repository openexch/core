// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.domain.AdminResult;
import com.openexchange.core.domain.ConfigKind;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.ReferencePriceRefusal;
import com.openexchange.core.domain.commands.CoreConfigCommand.MarketDef;
import com.openexchange.core.domain.commands.ReferencePriceConfigSetCommand;
import com.openexchange.core.infrastructure.Logger;

/**
 * The two commands of the outside price: the settings of a market (ADMIN) and the prices themselves (PRICE), applied to
 * each market's {@link ReferencePrice}. One frame of prices is {@link #begin}, {@link #entry} per market, {@link #end}.
 */
public final class ReferencePrices {

    private static final Logger LOG = Logger.getLogger(ReferencePrices.class);
    private static final int T_CONFIG = 82;

    private final CoreEngine engine;
    /** Refused entries by reason code. Node-local, not snapshotted. */
    private final long[] refused = new long[ReferencePriceRefusal.values().length];

    // the frame being applied
    private int frameAccepted;
    private int frameRefused;
    private int firstRefusedMarketId;
    private ReferencePriceRefusal firstReason;

    public ReferencePrices(final CoreEngine engine) {
        this.engine = engine;
    }

    public void applyConfigSet(final ReferencePriceConfigSetCommand c, final long timestamp) {
        if (engine.refuseUnconfigured() || engine.refusedByHold(82, c.correlationId, timestamp)) {
            return;
        }
        engine.observeLogTime(timestamp);
        if (engine.coreConfig().market(c.marketId) == null) {
            ack(c, AdminResult.REJECTED, CoreRejectReason.UNKNOWN_MARKET, c.configVersion);
            return;
        }
        final String invalid = ReferencePrice.invalid(c);
        if (invalid != null) {
            LOG.warn("ReferencePriceConfigSet REJECTED INVALID: market=%d configVersion=%d: %s", c.marketId, c.configVersion, invalid);
            ack(c, AdminResult.REJECTED, CoreRejectReason.INVALID, c.configVersion);
            return;
        }
        final ReferencePrice r = engine.orders().market(c.marketId).reference;
        if (c.configVersion <= r.configVersion) {
            final boolean same = c.configVersion == r.configVersion && c.configVersion != 0
                    && r.sameConfig(c, engine.clusterTime());
            ack(c, same ? AdminResult.DUPLICATE : AdminResult.STALE, CoreRejectReason.NONE, r.configVersion);
            return;
        }
        r.applyConfig(c, engine.clusterTime());
        ack(c, AdminResult.ACCEPTED, CoreRejectReason.NONE, r.configVersion);
        engine.eventSink().onConfigApplied(ConfigKind.REFERENCE, c.marketId, r.configVersion, engine.getLogPosition());
    }

    private void ack(final ReferencePriceConfigSetCommand c, final AdminResult result, final CoreRejectReason reason,
                     final long configVersion) {
        engine.eventSink().onAdminAck(c.correlationId, T_CONFIG, result, reason.code(), configVersion);
    }

    public void begin(final long timestamp) {
        engine.observeLogTime(timestamp);
        frameAccepted = 0;
        frameRefused = 0;
        firstRefusedMarketId = 0;
        firstReason = ReferencePriceRefusal.NONE;
    }

    /** One entry of a well-formed frame; {@code sender} is the session's authenticated id. */
    public void entry(final long sender, final int marketId, final int sourceId, final int state, final int sources,
                      final long price, final long priceTimeUs, final long ageUs) {
        final MarketDef market = engine.coreConfig().market(marketId);
        final ReferencePriceRefusal reason;
        if (market == null) {
            reason = ReferencePriceRefusal.UNKNOWN_MARKET;
        } else {
            final MarketRisk m = engine.orders().market(marketId);
            final long before = m.reference.followed;
            reason = m.reference.judge(sender, market, sourceId, state, sources, price, priceTimeUs, ageUs, m.lastTradeId,
                    engine.getLastLogTime(), engine.clusterTime());
            if (m.reference.followed != before) {
                LOG.info("reference price: market %d now follows sender %d (before: %s), logPosition=%d", marketId,
                        m.reference.followed, before == ReferencePrice.NOBODY ? "nobody" : Long.toString(before),
                        engine.getLogPosition());
            }
        }
        if (reason == ReferencePriceRefusal.NONE) {
            frameAccepted++;
            return;
        }
        refused[reason.code()]++;
        if (frameRefused++ == 0) {
            firstRefusedMarketId = marketId;
            firstReason = reason;
        }
    }

    public void end(final long correlationId) {
        engine.eventSink().onReferencePriceAck(correlationId, frameAccepted, frameRefused, firstRefusedMarketId, firstReason);
    }

    public long refusedCount(final ReferencePriceRefusal reason) {
        return refused[reason.code()];
    }
}
