// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure;

import io.aeron.CncFileDescriptor;
import io.aeron.CommonContext;
import io.aeron.exceptions.DriverTimeoutException;
import org.agrona.BufferUtil;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.NoSuchFileException;
import java.nio.file.StandardOpenOption;

/**
 * Is a media driver active in a directory: its cnc.dat exists, is initialised, and its heartbeat is fresh.
 *
 * <p>Aeron's {@link CommonContext#isDriverActive(File, long, java.util.function.Consumer)} checks that cnc.dat exists
 * and then maps it by name. A driver starting on the directory with its delete-on-start setting (the restart of an
 * aeronmd after a kill, while its old cnc.dat is still there) deletes the file between those two steps, and Aeron
 * then throws: {@code IllegalStateException: missing file for CnC file} when the second existence check sees it gone,
 * {@code NoSuchFileException} when the open does. A caller waiting for the driver would stop there instead of waiting.
 *
 * <p>This probe opens the file once and maps the open file, so no name is looked up twice: a cnc.dat that is not
 * there when it is opened is not active, and one deleted after the open stays mapped (its old heartbeat answers).
 * The heartbeat and version check is Aeron's own ({@link CommonContext#isDriverActive(long,
 * java.util.function.Consumer, java.nio.ByteBuffer)}), so a CnC version this client cannot use still throws. A file
 * not yet sized past its metadata, or created but not initialised within {@code heartbeatTimeoutMs}, is a driver still
 * starting: not active. Any other file error is thrown.
 */
public final class MediaDriverProbe {

    private MediaDriverProbe() {
    }

    /**
     * @param aeronDir           the driver's directory
     * @param heartbeatTimeoutMs a heartbeat older than this is a dead driver; also the bound on the wait for a
     *                           created cnc.dat to be initialised
     * @return true when a driver is active at {@code aeronDir}
     */
    public static boolean active(final File aeronDir, final long heartbeatTimeoutMs) {
        final MappedByteBuffer cnc = map(new File(aeronDir, CncFileDescriptor.CNC_FILE));
        if (cnc == null) {
            return false;
        }
        try {
            return CommonContext.isDriverActive(heartbeatTimeoutMs, ignored -> { }, cnc);
        } catch (final DriverTimeoutException e) {
            return false; // created but not initialised: the driver is still starting
        } finally {
            BufferUtil.free(cnc);
        }
    }

    /** The whole cnc.dat mapped through one open, or null when it is absent or not sized past its metadata. */
    static MappedByteBuffer map(final File cncFile) {
        try (FileChannel channel = FileChannel.open(cncFile.toPath(), StandardOpenOption.READ,
                StandardOpenOption.WRITE)) {
            final long size = channel.size();
            if (size <= CncFileDescriptor.META_DATA_LENGTH) {
                return null; // created, not sized yet: a driver still starting
            }
            return channel.map(FileChannel.MapMode.READ_WRITE, 0, size);
        } catch (final NoSuchFileException absent) {
            return null;
        } catch (final IOException e) {
            throw new UncheckedIOException("cannot read the media driver's " + cncFile, e);
        }
    }
}
