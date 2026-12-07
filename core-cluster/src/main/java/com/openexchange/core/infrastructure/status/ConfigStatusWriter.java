// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.status;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermission;
import java.util.EnumSet;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Writes this member's {@code config-status.json} into its cluster directory, on a thread of its own. The apply thread
 * only {@link #submit}s an immutable {@link ConfigStatus} (a reference swap and an unpark: no I/O, no lock, never
 * blocks); the writer thread takes the newest one (a value submitted while an older one is pending replaces it), renders
 * it and replaces the file atomically: {@code config-status.json.tmp} is written, fsynced and renamed over the file, then
 * the directory is fsynced. A reader sees the previous complete file or the new complete file, never a partial one.
 *
 * <p>A failed write is logged and counted ({@link #failures()}) and changes nothing else: nothing in the cluster reads
 * the file, waits for it or depends on it, and no exception leaves the writer thread. The next submitted value is
 * written as usual.</p>
 */
public final class ConfigStatusWriter implements AutoCloseable {

    public static final String FILE_NAME = "config-status.json";
    public static final String TEMP_NAME = FILE_NAME + ".tmp";
    private static final Set<PosixFilePermission> MODE_0644 = EnumSet.of(PosixFilePermission.OWNER_READ,
            PosixFilePermission.OWNER_WRITE, PosixFilePermission.GROUP_READ, PosixFilePermission.OTHERS_READ);

    /** Where the bytes go; the default replaces the file atomically. A test stands in a failing one. */
    @FunctionalInterface
    public interface FileReplace {
        void replace(Path dir, byte[] content) throws IOException;
    }

    /** tmp, fsync, rename over the file, fsync the directory. */
    public static final FileReplace ATOMIC = ConfigStatusWriter::replaceAtomically;

    private final Path dir;
    private final int member;
    private final Supplier<String> build;
    private final LongSupplier wallClockMicros;
    private final FileReplace io;
    private final AtomicReference<ConfigStatus> pending = new AtomicReference<>();
    private final AtomicLong submitted = new AtomicLong();
    private final AtomicLong writes = new AtomicLong();
    private final AtomicLong failures = new AtomicLong();
    private volatile String lastFailure;
    private volatile String lastWritten;
    private volatile boolean running = true;
    private volatile boolean closed;
    private final Thread thread;

    /**
     * @param dir   the member's cluster directory
     * @param build the member's build stamp, read on the writer thread (first write)
     */
    public static ConfigStatusWriter start(final Path dir, final int member, final Supplier<String> build) {
        return new ConfigStatusWriter(dir, member, build, ConfigStatusWriter::wallMicros, ATOMIC);
    }

    public ConfigStatusWriter(final Path dir, final int member, final Supplier<String> build,
                              final LongSupplier wallClockMicros, final FileReplace io) {
        this.dir = Objects.requireNonNull(dir, "dir");
        this.member = member;
        this.build = memoize(Objects.requireNonNull(build, "build"));
        this.wallClockMicros = Objects.requireNonNull(wallClockMicros, "wallClockMicros");
        this.io = Objects.requireNonNull(io, "io");
        this.thread = new Thread(this::run, "config-status-writer-" + member);
        this.thread.setDaemon(true);
        this.thread.start();
    }

    /** Apply thread: hand over the newest value. Never blocks, never throws for a non-null value. */
    public void submit(final ConfigStatus status) {
        if (closed) {
            failures.incrementAndGet(); // after close nothing is written: counted, never queued
            lastFailure = "submit after close";
            return;
        }
        pending.set(Objects.requireNonNull(status, "status"));
        submitted.incrementAndGet();
        LockSupport.unpark(thread);
    }

    public Path file() {
        return dir.resolve(FILE_NAME);
    }

    /** Values handed over by {@link #submit}. */
    public long submitted() {
        return submitted.get();
    }

    /** Files written. */
    public long writes() {
        return writes.get();
    }

    /** Writes that failed (logged; nothing else changes). */
    public long failures() {
        return failures.get();
    }

    /** The last failure's text, or null. */
    public String lastFailure() {
        return lastFailure;
    }

    /** The document of the last successful write, or null. */
    public String lastWritten() {
        return lastWritten;
    }

    /** True when nothing submitted is waiting or being written (tests). */
    public boolean idle() {
        return pending.get() == null && !busy;
    }

    /** True from before the writer takes a value until that value is written or counted as failed. */
    private volatile boolean busy;

    private void run() {
        while (true) {
            busy = true;
            final ConfigStatus next = pending.getAndSet(null);
            if (next == null) {
                busy = false;
                if (!running) {
                    return;
                }
                LockSupport.parkNanos(this, TimeUnit.SECONDS.toNanos(1));
                continue;
            }
            write(next);
            busy = false;
        }
    }

    private void write(final ConfigStatus status) {
        try {
            final String json = ConfigStatusJson.render(status, member, build.get(), wallClockMicros.getAsLong());
            io.replace(dir, json.getBytes(StandardCharsets.UTF_8));
            lastWritten = json;
            writes.incrementAndGet();
        } catch (final Throwable t) {
            failures.incrementAndGet();
            lastFailure = t.toString();
            try {
                System.err.println("[CONFIG-STATUS] write of " + dir.resolve(FILE_NAME) + " failed (configVersion "
                        + status.configVersion() + ", logPosition " + status.logPosition() + "): " + t
                        + "; the cluster is not affected");
            } catch (final Throwable ignored) {
                // logging must not take the writer down either
            }
        }
    }

    /** How long {@link #close} waits for the writer to finish what is pending. */
    static final long CLOSE_WAIT_MS = 1_000;

    /**
     * Stop the thread after it has written what is pending, waiting at most {@link #CLOSE_WAIT_MS}. A writer still
     * busy then (a hung disk) is left to finish on its own daemon thread: the wait is logged and counted as a failure,
     * and close returns. No I/O happens on the caller's thread.
     */
    @Override
    public void close() {
        closed = true;
        running = false;
        LockSupport.unpark(thread);
        try {
            thread.join(CLOSE_WAIT_MS);
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (thread.isAlive()) {
            failures.incrementAndGet();
            lastFailure = "close: the writer did not finish within " + CLOSE_WAIT_MS + " ms";
            System.err.println("[CONFIG-STATUS] " + lastFailure + " (" + dir.resolve(FILE_NAME)
                    + "); left to its daemon thread");
        }
    }

    static void replaceAtomically(final Path dir, final byte[] content) throws IOException {
        final Path tmp = dir.resolve(TEMP_NAME);
        try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING)) {
            final ByteBuffer buf = ByteBuffer.wrap(content);
            while (buf.hasRemaining()) {
                ch.write(buf);
            }
            try {
                Files.setPosixFilePermissions(tmp, MODE_0644); // before the fsync, so the mode is durable with the bytes
            } catch (final UnsupportedOperationException notPosix) {
                // a file system without POSIX modes keeps its default
            }
            ch.force(true);
        }
        Files.move(tmp, dir.resolve(FILE_NAME), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        try (FileChannel d = FileChannel.open(dir, StandardOpenOption.READ)) {
            d.force(true);
        }
    }

    /** Wall-clock micros since the epoch (writtenAt); not cluster time. */
    private static long wallMicros() {
        final java.time.Instant wall = java.time.Instant.now();
        return java.time.temporal.ChronoUnit.MICROS.between(java.time.Instant.EPOCH, wall);
    }

    private static Supplier<String> memoize(final Supplier<String> s) {
        final String[] value = new String[1];
        return () -> {
            if (value[0] == null) {
                value[0] = s.get();
            }
            return value[0];
        };
    }
}
