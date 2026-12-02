// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.determinism;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.domain.CoreEventSink;
import com.openexchange.core.domain.MoneyJournalSink;
import com.openexchange.core.domain.OrderJournalSink;
import com.openexchange.core.infrastructure.journal.MoneyJournal;
import com.openexchange.core.infrastructure.journal.OrderJournal;
import com.openexchange.core.infrastructure.journal.OrderJournalSettings;
import com.openexchange.core.infrastructure.publisher.CoreEventPublisher;
import org.agrona.concurrent.ringbuffer.OneToOneRingBuffer;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;

/**
 * The production encodings of a scenario run: every egress frame the {@link CoreEventPublisher} writes, every money
 * journal record the {@link MoneyJournal} writes and every order journal record the {@link OrderJournal} writes, each
 * copied as bytes the moment it is written. The engine's events reach both the rendering sink and the publisher.
 */
final class WireCapture {

    final List<byte[]> egress = new ArrayList<>();
    final List<byte[]> moneyJournal = new ArrayList<>();
    final List<byte[]> orderJournal = new ArrayList<>();

    private final CoreEventPublisher publisher = new CoreEventPublisher(
            (buffer, offset, length, channel, routing) -> {
                final byte[] frame = new byte[length];
                buffer.getBytes(offset, frame);
                egress.add(frame);
            }, () -> false, CoreEventPublisher.LiveBalanceTap.NONE);
    private final MoneyJournal money = new MoneyJournal(1 << 20);
    private final OrderJournal orders = new OrderJournal(OrderJournalSettings.defaults());

    /** Wire {@code engine}: its events to {@code rendering} and the publisher, its journals to the capture. */
    void attach(final CoreEngine engine, final CoreEventSink rendering) {
        engine.setEventSink(tee(rendering, publisher));
        engine.setMoneyJournalSink((MoneyJournalSink) Proxy.newProxyInstance(MoneyJournalSink.class.getClassLoader(),
                new Class<?>[]{MoneyJournalSink.class}, (proxy, method, args) -> {
                    final Object out = invoke(method, money, args);
                    drain(money.ringBuffer(), moneyJournal);
                    return out;
                }));
        engine.setOrderJournalSink((journalSeq, epoch, logPosition, order, kind, reason, lastPrice, lastQty, tradeId,
                                    holdRemaining, updatedAtUs, meReason, liquidity, meEpoch, meJournalSeq,
                                    meLogPosition, meTimestampUs) -> {
            orders.onOrderEvent(journalSeq, epoch, logPosition, order, kind, reason, lastPrice, lastQty, tradeId,
                    holdRemaining, updatedAtUs, meReason, liquidity, meEpoch, meJournalSeq, meLogPosition,
                    meTimestampUs);
            drain(orders.ringBuffer(), orderJournal);
        });
    }

    private static CoreEventSink tee(final CoreEventSink a, final CoreEventSink b) {
        return (CoreEventSink) Proxy.newProxyInstance(CoreEventSink.class.getClassLoader(),
                new Class<?>[]{CoreEventSink.class}, (proxy, method, args) -> {
                    if (method.getDeclaringClass() == Object.class) {
                        return method.invoke(a, args);
                    }
                    invoke(method, a, args);
                    return invoke(method, b, args);
                });
    }

    private static Object invoke(final java.lang.reflect.Method method, final Object target, final Object[] args)
            throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (final InvocationTargetException e) {
            throw e.getCause();
        }
    }

    private static void drain(final OneToOneRingBuffer ring, final List<byte[]> into) {
        ring.read((msgTypeId, buffer, index, length) -> {
            final byte[] record = new byte[length];
            buffer.getBytes(index, record);
            into.add(record);
        });
    }
}
