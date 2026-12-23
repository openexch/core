// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.core.TestClusterTime;
import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.gate.OrderEntryGate;
import com.openexchange.core.application.engine.order.OrderEngine;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.OrderStatus;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import com.openexchange.core.domain.commands.DepositCommand;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.ConfigDecision;
import com.openexchange.core.infrastructure.generated.MeEngineConfigEncoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.RegisterSessionEncoder;
import com.openexchange.core.infrastructure.generated.SessionClass;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.HexFormat;

import static org.junit.Assert.*;

public class OfflineRestoreMainTest {
    public static void main(final String[] args) throws Exception {
        export(Path.of(args[0]), true);
    }

    @Rule public final TemporaryFolder temp = new TemporaryFolder();

    private static byte[] image(final CoreLogApplier writer) {
        final var out = new ExpandableArrayBuffer();
        final int length = writer.serialize(out);
        return Arrays.copyOf(out.byteArray(), length);
    }

    private static void callback(final DataOutputStream out, final int kind, final long position, final byte[] bytes)
            throws IOException {
        out.writeByte(kind);
        out.writeLong(position);
        out.writeLong(position);
        out.writeLong(17);
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    /** Generate the terminal witness on the uninterrupted writer, independently of the offline reader. */
    static String export(final Path dir, final boolean bind) throws Exception {
        final var writer = TestClusterTime.bound(new CoreLogApplier(() -> fail("config")));
        V3Genesis.adopt(writer.engine(), 1);
        Files.write(dir.resolve("snapshot.bin"), image(writer));
        final byte[] principal = SessionedLog.principalOf(SessionClass.BRIDGE);
        final byte[] term = java.nio.ByteBuffer.allocate(4).putInt(CoreMemberCompat.own().appVersion()).array();
        writer.onNewLeadershipTermEvent(17, 192, 192, java.util.concurrent.TimeUnit.MICROSECONDS, CoreMemberCompat.own().appVersion());
        writer.onSessionOpen(17, 256, 256, principal);
        final var header = new MessageHeaderEncoder();
        final var buffer = new ExpandableArrayBuffer();
        final var registration = new RegisterSessionEncoder().wrapAndApplyHeader(buffer, 0, header)
                .correlationId(2).sessionClass(SessionClass.BRIDGE).readerKind((short) 0)
                .resumable(BoolFlag.TRUE).identity(0).sourceEpoch(0);
        registration.channels().clear().acks(true).control(true).dispatch(true);
        final byte[] register = Arrays.copyOf(buffer.byteArray(), MessageHeaderEncoder.ENCODED_LENGTH + registration.encodedLength());
        writer.onSessionMessage(17, 384, 384, new UnsafeBuffer(register), 0, register.length);
        final var config = new MeEngineConfigEncoder().wrapAndApplyHeader(buffer, 0, header)
                .egressSeq(1).journalSeq(1).meEpoch(V3Genesis.GENESIS_ID).configVersion(1).behaviorVersion(2)
                .ledgerCapacity(4096).maxWireVersion(13).decision(ConfigDecision.FRESH);
        final byte[] fresh = Arrays.copyOf(buffer.byteArray(), MessageHeaderEncoder.ENCODED_LENGTH + config.encodedLength());
        if (bind) {
            writer.onSessionMessage(17, 512, 512, new UnsafeBuffer(fresh), 0, fresh.length);
            assertEquals(1, writer.engine().feed().lastAppliedJournalSeq());
        }
        final byte[] witness = MessageDigest.getInstance("SHA-256").digest(image(writer));
        try (var out = new DataOutputStream(Files.newOutputStream(dir.resolve("replay.bin")))) {
            out.writeBytes("OER2");
            out.writeLong(128);
            out.writeLong(bind ? 512 : 384);
            out.writeByte(2);
            out.writeInt(bind ? 4 : 3);
            out.write(witness);
            callback(out, 5, 192, term);
            callback(out, 1, 256, principal);
            callback(out, 3, 384, register);
            if (bind) {
                callback(out, 3, 512, fresh);
            }
        }
        return HexFormat.of().formatHex(witness);
    }

    @Test public void armedStopKeepsItsHoldButHasNoPairedMatchOrder() throws Exception {
        final Path dir = temp.getRoot().toPath();
        final var writer = TestClusterTime.bound(new CoreLogApplier(() -> fail("config")));
        final var engine = writer.engine();
        V3Genesis.boot(engine, 1);
        engine.gate().clearAll(OrderEntryGate.GLOBAL);
        engine.orders().workingChanged(OrderEntryGate.GLOBAL);
        final long one = 100_000_000L;
        final var deposit = new DepositCommand();
        deposit.reset();
        deposit.setUserId(2);
        deposit.setAssetId(1);
        deposit.setAmount(one);
        engine.applyCommand(CoreEngine.CMD_DEPOSIT, deposit, 2);
        engine.orders().applyMarketTick(1, 1, 100 * one, 101 * one, 0, 0, V3Genesis.GENESIS_ID, 3);
        final var stop = new CreateOrderCommand();
        stop.reset();
        stop.userId = 2;
        stop.marketId = 1;
        stop.side = 1;
        stop.orderType = OrderEngine.TYPE_STOP_LOSS;
        stop.stopPrice = 95 * one;
        stop.quantity = one;
        stop.requestIdHigh = 1;
        stop.requestIdLow = 1;
        engine.orders().applyCreate(stop, 4);
        final var order = engine.orders().orders().get(1);
        assertEquals(OrderStatus.PENDING_TRIGGER.code(), order.statusCode());
        assertEquals(one, order.holdAmount);
        assertFalse(order.hasLeg());

        for (final long leg : new long[] {0, 99}) {
            order.currentLegId = leg;
            final byte[] snapshot = image(writer);
            Files.write(dir.resolve("snapshot.bin"), snapshot);
            try (var out = new DataOutputStream(Files.newOutputStream(dir.resolve("replay.bin")))) {
                out.writeBytes("OER2");
                out.writeLong(128);
                out.writeLong(256);
                out.writeByte(2);
                out.writeInt(1);
                writer.onNewLeadershipTermEvent(17, 256, 256, java.util.concurrent.TimeUnit.MICROSECONDS, 0);
                out.write(MessageDigest.getInstance("SHA-256").digest(image(writer)));
                callback(out, 5, 256, new byte[4]);
            }
            if (leg == 0) {
                final String report = OfflineRestoreMain.verify(dir);
                assertTrue(report, report.contains("\"liveOrders\":0"));
                assertTrue(report, report.contains(HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest())));
            } else {
                assertThrows(IllegalStateException.class, () -> OfflineRestoreMain.verify(dir));
            }
        }
    }

    @Test public void restoresAndReplaysBridgeBind() throws Exception {
        final Path dir = temp.getRoot().toPath();
        final String expected = export(dir, true);
        final String report = OfflineRestoreMain.verify(dir);
        assertTrue(report, report.contains(expected));
        assertTrue(report, report.contains("\"journalSeq\":1"));
        assertTrue(report, report.contains("\"events\":4"));
    }

    /** The leader's build is replicated state: an export that does not carry it cannot be replayed. */
    @Test public void refusesATermWithoutItsAppVersionAndTheFormatThatHadNone() throws Exception {
        final Path dir = temp.getRoot().toPath();
        export(dir, true);
        final var log = dir.resolve("replay.bin");
        final byte[] bytes = Files.readAllBytes(log);
        final byte[] first = bytes.clone();
        first[3] = '1';
        Files.write(log, first);
        assertThrows(IOException.class, () -> OfflineRestoreMain.verify(dir));
        // the first callback is the term: kind 1, position 8, timestamp 8, id 8, length 4, then its four bytes
        final int head = 4 + 8 + 8 + 1 + 4 + 32;
        final byte[] without = new byte[bytes.length - 4];
        System.arraycopy(bytes, 0, without, 0, head + 29);
        System.arraycopy(bytes, head + 33, without, head + 29, bytes.length - head - 33);
        without[head + 28] = 0;
        Files.write(log, without);
        assertEquals("a term needs its app version",
                assertThrows(IOException.class, () -> OfflineRestoreMain.verify(dir)).getMessage());
        Files.write(log, bytes);
        OfflineRestoreMain.verify(dir);
    }

    @Test public void unboundEvenWithValidWitnessFails() throws Exception {
        final Path dir = temp.getRoot().toPath();
        export(dir, false);
        assertThrows(IllegalStateException.class, () -> OfflineRestoreMain.verify(dir));
    }

    @Test public void refusesWrongWitnessBrokenBoundsAndCorruptSnapshot() throws Exception {
        final Path dir = temp.getRoot().toPath();
        export(dir, true);
        final var log = dir.resolve("replay.bin");
        final byte[] bytes = Files.readAllBytes(log);
        for (final int offset : new int[] {0, 19, 25, 64}) {
            final var changed = bytes.clone();
            changed[offset] ^= 1;
            Files.write(log, changed);
            assertThrows(IOException.class, () -> OfflineRestoreMain.verify(dir));
        }
        for (final int delta : new int[] {-1, 1}) {
            Files.write(log, Arrays.copyOf(bytes, bytes.length + delta));
            assertThrows(IOException.class, () -> OfflineRestoreMain.verify(dir));
        }
        Files.write(log, bytes);
        final var snapshot = dir.resolve("snapshot.bin");
        final byte[] corrupt = Files.readAllBytes(snapshot);
        corrupt[corrupt.length - 1] ^= 1;
        Files.write(snapshot, corrupt);
        assertThrows(RuntimeException.class, () -> OfflineRestoreMain.verify(dir));
    }
}
