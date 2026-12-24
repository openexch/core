// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.cluster.time.ClusterTime;
import com.openexchange.core.domain.CoreEventSink;
import com.openexchange.core.domain.DispatchKind;
import com.openexchange.core.domain.ReleaseScope;

/**
 * How a pending ME command becomes a MeDispatch frame, one rule per core behaviour. The matching engine compares a
 * repeat with the command it already took, so a repeat must carry the same fields as the first send: a record keeps
 * the behaviour it was minted under ({@code mintBehaviour}) and both sends are built here, by that behaviour's rule,
 * also when the recorded behaviour moved on in between.
 */
interface DispatchRule {

    /**
     * The command in flight of {@code o}, computed from the record alone; {@code time} is the unit its times are in.
     *
     * @return whether it is a create that trades now or not at all in the match engine and carries no time limit
     */
    boolean trading(CoreEventSink sink, boolean repeat, CoreOrder o, ClusterTime time);

    /** The release of {@code b}. */
    void release(CoreEventSink sink, boolean repeat, ReleaseBacklog.Entry b);

    /** The cancel of the leg {@code b} left behind. */
    void orphanCancel(CoreEventSink sink, boolean repeat, ReleaseBacklog.Entry b);

    /** The rule of {@code behaviour}; a behaviour without one is refused. */
    static DispatchRule of(final int behaviour) {
        if (behaviour == 5) {
            return Behaviour5.INSTANCE;
        }
        throw new IllegalStateException("no dispatch rule for core behaviour " + behaviour);
    }

    /** First send and repeat differ only in who gets the frame. */
    static void send(final CoreEventSink sink, final boolean repeat, final long seq, final long idHigh, final long idLow,
                     final DispatchKind kind, final long userId, final long orderId, final long oldLeg, final int marketId,
                     final int orderType, final int side, final long price, final long quantity, final long budget,
                     final int timeInForce, final ReleaseScope scope, final long expectedOldRemaining,
                     final long executeBeforeUs) {
        if (repeat) {
            sink.onMeDispatchReply(seq, idHigh, idLow, kind, userId, orderId, oldLeg, marketId, orderType, side, price,
                    quantity, budget, timeInForce, scope, expectedOldRemaining, executeBeforeUs);
        } else {
            sink.onMeDispatch(seq, idHigh, idLow, kind, userId, orderId, oldLeg, marketId, orderType, side, price,
                    quantity, budget, timeInForce, scope, expectedOldRemaining, executeBeforeUs);
        }
    }

    /** Behaviour 5. */
    final class Behaviour5 implements DispatchRule {

        static final Behaviour5 INSTANCE = new Behaviour5();

        /** So long after the core took it a MARKET, IOC or FOK order may still execute. A constant of this behaviour. */
        static final long EXECUTE_WITHIN_US = 10_000_000L;

        private Behaviour5() {
        }

        @Override
        public boolean trading(final CoreEventSink sink, final boolean repeat, final CoreOrder o, final ClusterTime time) {
            final DispatchKind kind;
            long oldLeg = 0L;
            long price = 0L;
            long quantity = 0L;
            long budget = 0L;
            long expectedOldRemaining = 0L;
            int timeInForce = 0; // only a create carries one
            long executeBeforeUs = 0L;
            switch (o.pendingKind) {
                case CoreOrder.PK_CANCEL:
                    kind = DispatchKind.CANCEL;
                    oldLeg = o.currentLegId;
                    break;
                case CoreOrder.PK_AMEND:
                    kind = DispatchKind.AMEND;
                    oldLeg = o.oldLegId;
                    price = o.pendingPrice;
                    quantity = o.pendingLegQty; // the minted quantity, never recomputed from fills inside the window
                    expectedOldRemaining = o.pendingExpectedOldRemaining;
                    break;
                case CoreOrder.PK_CREATE:
                    kind = DispatchKind.CREATE;
                    price = OrderEngine.createPrice(o); // the stored worst price, never one from the quote of now
                    quantity = OrderEngine.createQuantity(o);
                    budget = o.budget;
                    timeInForce = OrderEngine.createTimeInForce(o);
                    executeBeforeUs = executeBefore(o, time);
                    break;
                default:
                    throw new IllegalStateException("order " + o.orderId + " has no command in flight");
            }
            send(sink, repeat, o.pendingDispatchSeq, o.orderId, ((long) o.attempt << 2) | kind.code(), kind, o.userId,
                    o.orderId, oldLeg, o.marketId, OrderEngine.meOrderType(o), o.side, price, quantity, budget,
                    timeInForce, ReleaseScope.UP_TO, expectedOldRemaining, executeBeforeUs);
            return kind == DispatchKind.CREATE && executeBeforeUs == 0L
                    && (OrderEngine.meOrderType(o) == OrderEngine.TYPE_MARKET || timeInForce != OrderEngine.TIF_GTC);
        }

        /**
         * An order that trades now or not at all is not executed late: the customer would get the price of another
         * moment. It is judged by the order's own type, not by the one that is sent: what a fired stop sends protects
         * the customer and has no limit. From the record alone, so a repeat carries the same value.
         */
        private static long executeBefore(final CoreOrder o, final ClusterTime time) {
            final boolean immediate = o.orderType == OrderEngine.TYPE_MARKET
                    || OrderEngine.createTimeInForce(o) != OrderEngine.TIF_GTC;
            return immediate && !OrderEngine.isTriggered(o.orderType) ? time.toMicros(o.createdAtUs) + EXECUTE_WITHIN_US
                    : 0L;
        }

        @Override
        public void release(final CoreEventSink sink, final boolean repeat, final ReleaseBacklog.Entry b) {
            send(sink, repeat, b.dispatchSeq, b.orderId, b.floor, DispatchKind.RELEASE_ID, 0L, 0L, 0L, 0, 0, 0, 0L, 0L,
                    0L, 0, OrderEngine.scopeOf(b.scope), 0L, 0L);
        }

        @Override
        public void orphanCancel(final CoreEventSink sink, final boolean repeat, final ReleaseBacklog.Entry b) {
            send(sink, repeat, b.dispatchSeq, b.orderId, ((long) b.attempt << 2) | DispatchKind.CANCEL.code(),
                    DispatchKind.CANCEL, b.userId, b.orderId, b.legId, b.marketId, b.meOrderType, b.side, 0L, 0L, 0L, 0,
                    ReleaseScope.UP_TO, 0L, 0L);
        }
    }
}
