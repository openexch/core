// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.status;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

/**
 * The writer thread of {@code config-status.json}: the integer rule of the document, the atomic replace (a reader
 * never sees a partial file, the file is replaced by a rename, no temp file is left), latest value wins, and a failing
 * write is counted and changes nothing else (the thread keeps writing later values).
 */
public class ConfigStatusWriterTest {

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    static ConfigStatus status(final long configVersion, final Long logPosition) {
        return new ConfigStatus(0x5EEDL, configVersion, 4, 13, true, logPosition == null ? null : 1_700_000_000_000_000L, logPosition,
                List.of(new ConfigStatus.AssetRow(0, "USD", 8), new ConfigStatus.AssetRow(1, "BTC", 8)),
                List.of(new ConfigStatus.MarketRow(1, "BTC-USD", 1, 0, 100, 100, 100_000_000_000_000L, 1_000)),
                List.of(new ConfigStatus.RiskRow(1, 3, 1, Long.MAX_VALUE, 0, Long.MAX_VALUE, 2_000, 100,
                        1_000, 500, Long.MAX_VALUE, 500)), 2, 60_000, 900_000, 65_536, 1_000_000, 2_000_000, 3_000_000,
                logPosition == null ? null : new ConfigStatus.MeBinding(0x5EEDL, 2, 2, 4_096, 12));
    }

    private static void awaitIdle(final ConfigStatusWriter w) throws InterruptedException {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!w.idle()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("the writer did not finish: submitted " + w.submitted() + " writes " + w.writes()
                        + " failures " + w.failures());
            }
            Thread.sleep(1);
        }
    }

    @Test
    public void theDocumentHasTheFormatKeysInOrderAndLargeIntegersAsStrings() {
        assertEquals("9007199254740991", ConfigStatusJson.integer((1L << 53) - 1));
        assertEquals("\"9007199254740992\"", ConfigStatusJson.integer(1L << 53));
        assertEquals("-9007199254740991", ConfigStatusJson.integer(-((1L << 53) - 1)));
        assertEquals("\"-9007199254740992\"", ConfigStatusJson.integer(-(1L << 53)));
        assertEquals("\"9223372036854775807\"", ConfigStatusJson.integer(Long.MAX_VALUE));
        assertEquals("{\"format\":\"oe-config-status/1\",\"engine\":\"core\",\"member\":2,\"build\":\"b\\\"1\\\\x\","
                        + "\"genesisId\":24301,\"configVersion\":7,\"behaviourVersion\":4,\"maxWireVersion\":13,\"moneyJournalEnabled\":true,"
                        + "\"appliedAt\":1700000000000000,"
                        + "\"logPosition\":640,\"writtenAt\":99,"
                        + "\"assets\":[{\"assetId\":0,\"code\":\"USD\",\"scale\":8},{\"assetId\":1,\"code\":\"BTC\",\"scale\":8}],"
                        + "\"markets\":[{\"marketId\":1,\"symbol\":\"BTC-USD\",\"baseAssetId\":1,\"quoteAssetId\":0,"
                        + "\"tickSize\":100,\"minPrice\":100,\"maxPrice\":100000000000000,\"lotSize\":1000}],"
                        + "\"risk\":[{\"marketId\":1,\"riskConfigVersion\":3,\"minQuantity\":1,"
                        + "\"maxQuantity\":\"9223372036854775807\",\"minNotional\":0,\"maxNotional\":\"9223372036854775807\","
                        + "\"priceCollarBps\":2000,\"maxOrdersPerSec\":100,\"maxOrdersPerMin\":1000,\"maxOpenOrders\":500,"
                        + "\"maxPositionPerMarket\":\"9223372036854775807\",\"marketBuySlippageBps\":500}],"
                        + "\"limits\":{\"limitsVersion\":2,\"orderRequestTtlMs\":60000,\"moneyRequestTtlMs\":900000,"
                        + "\"orderEventRingCapacity\":65536,\"maxRememberedRequests\":1000000,\"maxUsers\":2000000,\"maxOpenOrders\":3000000},\"meBinding\":{\"boundMeEpoch\":24301,"
                        + "\"meConfigVersion\":2,\"meBehaviorVersion\":2,\"meLedgerCapacity\":4096,\"meMaxWireVersion\":12}}",
                ConfigStatusJson.render(status(7, 640L), 2, "b\"1\\x", 99));
        final String restored = ConfigStatusJson.render(status(7, null), 2, "b", 99);
        assertTrue(restored, restored.contains("\"appliedAt\":null,\"logPosition\":null,\"writtenAt\":99,"));
        assertTrue("an unbound feed writes meBinding null: " + restored, restored.endsWith("},\"meBinding\":null}"));
    }

    @Test
    public void aWriteReplacesTheFileByRenameWithMode0644AndLeavesNoTempFile() throws Exception {
        final Path dir = tmp.newFolder().toPath();
        try (ConfigStatusWriter w = new ConfigStatusWriter(dir, 1, () -> "build-1", () -> 5L, ConfigStatusWriter.ATOMIC)) {
            w.submit(status(1, 64L));
            awaitIdle(w);
            final Path file = dir.resolve(ConfigStatusWriter.FILE_NAME);
            assertEquals(ConfigStatusJson.render(status(1, 64L), 1, "build-1", 5L), Files.readString(file));
            assertEquals("rw-r--r--", PosixFilePermissions.toString(Files.getPosixFilePermissions(file)));
            assertFalse("no temp file is left", Files.exists(dir.resolve(ConfigStatusWriter.TEMP_NAME)));
            final Object inode = Files.getAttribute(file, "unix:ino");
            w.submit(status(2, 128L));
            awaitIdle(w);
            assertEquals(ConfigStatusJson.render(status(2, 128L), 1, "build-1", 5L), Files.readString(file));
            // a new inode: the file was replaced by a rename, never opened and rewritten in place
            assertNotEquals("the file is replaced, not rewritten in place", inode, Files.getAttribute(file, "unix:ino"));
            assertEquals(2, w.writes());
            assertEquals(0, w.failures());
        }
    }

    /**
     * A reader polling the file while the writer replaces it many times sees only complete documents it was given: never
     * an empty, truncated or mixed file. Each document has a different length, so a partial one cannot pass.
     */
    @Test
    public void aReaderNeverSeesAPartialFile() throws Exception {
        final Path dir = tmp.newFolder().toPath();
        final Path file = dir.resolve(ConfigStatusWriter.FILE_NAME);
        final int n = 600;
        final Set<String> valid = new HashSet<>();
        for (int i = 1; i <= n; i++) {
            valid.add(ConfigStatusJson.render(status(i, (long) 64 * i * i), 0, "b", 1L));
        }
        final AtomicBoolean done = new AtomicBoolean();
        final AtomicInteger reads = new AtomicInteger();
        final List<String> bad = new ArrayList<>();
        final Thread reader = new Thread(() -> {
            while (!done.get()) {
                try {
                    final String s = new String(Files.readAllBytes(file), StandardCharsets.UTF_8);
                    reads.incrementAndGet();
                    if (!valid.contains(s) && bad.size() < 5) {
                        bad.add(s.length() + " bytes: " + s.substring(0, Math.min(80, s.length())));
                    }
                } catch (final NoSuchFileException notYet) {
                    // before the first write
                } catch (final IOException e) {
                    bad.add(e.toString());
                }
            }
        });
        reader.start();
        try (ConfigStatusWriter w = new ConfigStatusWriter(dir, 0, () -> "b", () -> 1L, ConfigStatusWriter.ATOMIC)) {
            for (int i = 1; i <= n; i++) {
                w.submit(status(i, (long) 64 * i * i));
                awaitIdle(w); // every value is written, so the reader races every replace
            }
            assertEquals(n, w.writes());
        } finally {
            done.set(true);
            reader.join();
        }
        assertTrue("the reader read while the writer wrote: " + reads.get(), reads.get() > n);
        assertTrue("a reader saw a partial or foreign file: " + bad, bad.isEmpty());
    }

    @Test
    public void theNewestValueWinsWhileTheDiskIsSlow() throws Exception {
        final Path dir = tmp.newFolder().toPath();
        final CountDownLatch gate = new CountDownLatch(1);
        final ConfigStatusWriter.FileReplace slow = (d, bytes) -> {
            try {
                gate.await();
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            ConfigStatusWriter.ATOMIC.replace(d, bytes);
        };
        try (ConfigStatusWriter w = new ConfigStatusWriter(dir, 0, () -> "b", () -> 1L, slow)) {
            for (int i = 1; i <= 50; i++) {
                w.submit(status(i, 64L * i)); // never blocks, the disk is held
            }
            gate.countDown();
            awaitIdle(w);
            assertEquals(ConfigStatusJson.render(status(50, 64L * 50), 0, "b", 1L),
                    Files.readString(dir.resolve(ConfigStatusWriter.FILE_NAME)));
            assertTrue("older values were dropped, not queued: " + w.writes(), w.writes() <= 2);
        }
    }

    @Test
    public void aFailingWriteIsCountedAndTheNextValueIsWritten() throws Exception {
        final Path dir = tmp.newFolder().toPath();
        final AtomicInteger mode = new AtomicInteger();
        final ConfigStatusWriter.FileReplace faulty = (d, bytes) -> {
            switch (mode.get()) {
                case 0 -> throw new IOException("injected: disk full");
                case 1 -> throw new IllegalStateException("injected: runtime");
                case 2 -> throw new AssertionError("injected: error");
                default -> ConfigStatusWriter.ATOMIC.replace(d, bytes);
            }
        };
        try (ConfigStatusWriter w = new ConfigStatusWriter(dir, 0, () -> "b", () -> 1L, faulty)) {
            for (int i = 0; i < 3; i++) {
                mode.set(i);
                w.submit(status(i + 1, 64L));
                awaitIdle(w);
                assertEquals("failure " + i + " is counted", i + 1, w.failures());
                assertFalse("nothing is written", Files.exists(dir.resolve(ConfigStatusWriter.FILE_NAME)));
            }
            assertTrue(w.lastFailure(), w.lastFailure().contains("injected: error"));
            mode.set(3);
            w.submit(status(4, 256L));
            awaitIdle(w);
            assertEquals("the thread survived every failure and wrote the next value",
                    ConfigStatusJson.render(status(4, 256L), 0, "b", 1L), Files.readString(dir.resolve(ConfigStatusWriter.FILE_NAME)));
            assertEquals(1, w.writes());
            assertEquals(3, w.failures());
        }
    }

    /** A real file system failure (the temp name is taken by a non-empty directory) is counted the same way. */
    @Test
    public void aRealFileSystemFailureIsCountedAndLeavesTheOldFile() throws Exception {
        final Path dir = tmp.newFolder().toPath();
        try (ConfigStatusWriter w = new ConfigStatusWriter(dir, 0, () -> "b", () -> 1L, ConfigStatusWriter.ATOMIC)) {
            w.submit(status(1, 64L));
            awaitIdle(w);
            final String first = Files.readString(dir.resolve(ConfigStatusWriter.FILE_NAME));
            Files.createDirectories(dir.resolve(ConfigStatusWriter.TEMP_NAME).resolve("blocker"));
            w.submit(status(2, 128L));
            awaitIdle(w);
            assertEquals(1, w.failures());
            assertEquals("the complete previous file stays", first, Files.readString(dir.resolve(ConfigStatusWriter.FILE_NAME)));
        }
    }

    /** A hung disk: close waits about a second, counts it and returns; it never blocks its caller longer. */
    @Test
    public void closeWaitsBoundedForAHungDisk() throws Exception {
        final Path dir = tmp.newFolder().toPath();
        final CountDownLatch never = new CountDownLatch(1);
        final ConfigStatusWriter w = new ConfigStatusWriter(dir, 0, () -> "b", () -> 1L, (d, bytes) -> {
            try {
                never.await();
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        try {
            w.submit(status(1, 64L));
            final long start = System.nanoTime();
            w.close();
            final long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            assertTrue("close returned after " + ms + " ms", ms >= ConfigStatusWriter.CLOSE_WAIT_MS - 50 && ms < 3_000);
            assertEquals("the unfinished close is counted", 1, w.failures());
            assertTrue(w.lastFailure(), w.lastFailure().startsWith("close: the writer did not finish"));
        } finally {
            never.countDown();
        }
    }

    @Test
    public void aSubmitAfterCloseIsCountedAndNotWritten() throws Exception {
        final Path dir = tmp.newFolder().toPath();
        final ConfigStatusWriter w = new ConfigStatusWriter(dir, 0, () -> "b", () -> 1L, ConfigStatusWriter.ATOMIC);
        w.close();
        w.submit(status(1, 64L));
        assertEquals(1, w.failures());
        assertEquals("submit after close", w.lastFailure());
        Thread.sleep(50);
        assertFalse(Files.exists(dir.resolve(ConfigStatusWriter.FILE_NAME)));
    }

    @Test
    public void closeWritesWhatIsPending() throws Exception {
        final Path dir = tmp.newFolder().toPath();
        final ConfigStatusWriter w = new ConfigStatusWriter(dir, 0, () -> "b", () -> 1L, ConfigStatusWriter.ATOMIC);
        w.submit(status(9, 640L));
        w.close();
        assertEquals(ConfigStatusJson.render(status(9, 640L), 0, "b", 1L),
                Files.readString(dir.resolve(ConfigStatusWriter.FILE_NAME)));
    }
}
