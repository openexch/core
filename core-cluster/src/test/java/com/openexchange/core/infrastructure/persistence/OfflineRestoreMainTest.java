// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.core.TestClusterTime;
import com.openexchange.core.determinism.V3Genesis;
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
            out.writeBytes("OER1");
            out.writeLong(128);
            out.writeLong(bind ? 512 : 384);
            out.writeByte(2);
            out.writeInt(bind ? 3 : 2);
            out.write(witness);
            callback(out, 1, 256, principal);
            callback(out, 3, 384, register);
            if (bind) {
                callback(out, 3, 512, fresh);
            }
        }
        return HexFormat.of().formatHex(witness);
    }

    @Test public void restoresAndReplaysBridgeBind() throws Exception {
        final Path dir = temp.getRoot().toPath();
        final String expected = export(dir, true);
        final String report = OfflineRestoreMain.verify(dir);
        assertTrue(report, report.contains(expected));
        assertTrue(report, report.contains("\"journalSeq\":1"));
        assertTrue(report, report.contains("\"events\":3"));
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
