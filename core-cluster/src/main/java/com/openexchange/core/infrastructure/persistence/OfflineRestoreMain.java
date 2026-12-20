// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.core.application.engine.order.CoreOrder;
import com.openexchange.core.domain.OrderStatus;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;

/** Read-only engine verifier. No member, archive, bridge, journal or network is started. */
public final class OfflineRestoreMain {
    private OfflineRestoreMain() { }

    public static void main(final String[] args) throws Exception {
        if (args.length != 1) {
            throw new IllegalArgumentException("expected one offline export directory");
        }
        final var output = System.out;
        System.setOut(System.err);
        output.println(verify(Path.of(args[0])));
    }

    static String verify(final Path directory) throws Exception {
        final Runnable refuse = () -> { throw new IllegalStateException("incompatible core config"); };
        final var reader = new CoreLogApplier(refuse, refuse);
        final var replay = OfflineReplay.verify(directory, reader,
                unit -> reader.bindClusterTime(unit, "offline replay"), reader::stampLogPosition);
        final var demux = reader.demuxer();
        if (reader.failed() || demux.schemaRejectCount() != 0 || demux.aboveCeilingDropCount() != 0
                || demux.decodeRejectCount() != 0 || demux.applyErrorCount() != 0 || demux.unknownTemplateCount() != 0
                || demux.frameShapeRejectCount() != 0 || demux.unhandledTemplateCount() != 0
                || demux.unconfiguredRefusedCount() != 0 || demux.unauthorisedCount() != 0) {
            throw new IllegalStateException("core replay refused input");
        }
        final var engine = reader.engine();
        engine.verifyRestoredInvariants();
        final var feed = engine.feed();
        final var orders = engine.orders();
        if (!engine.configured() || feed.boundMeEpoch() <= 0 || feed.boundMeEpoch() != engine.recordedGenesisId()
                || feed.lastAppliedJournalSeq() <= 0 || feed.latched() || feed.lastSkippedJournalSeq() != 0
                || engine.getSettleFaultCount() != 0 || engine.getSettleRejectCount() != 0
                || orders.pendingCommands() != 0 || orders.backlog().size() != 0 || orders.quarantinedLive() != 0
                || orders.orderFaultCount() != 0 || orders.meInvalidCount() != 0) {
            throw new IllegalStateException("core has no clean bound settlement cut");
        }
        final var digest = MessageDigest.getInstance("SHA-256");
        final var key = ByteBuffer.allocate(Long.BYTES);
        final int[] live = {0};
        orders.orders().forEachByOrderId(order -> {
            if (order.orderId <= 0 || order.pendingKind != CoreOrder.PK_NONE || order.has(CoreOrder.F_QUARANTINED)
                    || order.has(CoreOrder.F_ME_RELEASED) || order.has(CoreOrder.F_DISPATCH_PENDING)) {
                throw new IllegalStateException("unresolved core order");
            }
            // Armed stops remain in the Core ledger and trigger book until fire() issues a CREATE.
            if (order.statusCode() == OrderStatus.PENDING_TRIGGER.code()) {
                if (order.hasLeg() || order.oldLegId != 0) {
                    throw new IllegalStateException("armed core order has a Match leg");
                }
            } else if (!order.isTerminal()) {
                if (!order.hasLeg()) {
                    throw new IllegalStateException("working core order has no Match leg");
                }
                digest.update(key.putLong(0, order.orderId).array());
                live[0]++;
            }
        });
        return String.format(java.util.Locale.ROOT, """
                {"engine":"core","snapshotPosition":%d,"targetPosition":%d,"events":%d,"stateSha256":"%s",\
                "meEpoch":%d,"journalSeq":%d,"tradeId":%d,"liveOrders":%d,"liveOrdersSha256":"%s","pendingCommands":0}""",
                replay.snapshotPosition(), replay.targetPosition(), replay.events(), replay.stateSha256(),
                feed.boundMeEpoch(), feed.lastAppliedJournalSeq(), engine.getLastAppliedTradeId(),
                live[0], HexFormat.of().formatHex(digest.digest()));
    }
}
