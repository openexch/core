// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.bridge;

import com.openexchange.cluster.auth.ClusterCredentials;
import com.openexchange.cluster.auth.ClusterSessionClass;
import com.openexchange.core.infrastructure.MediaDriverProbe;
import com.openexchange.core.infrastructure.generated.AdminResult;
import com.openexchange.core.infrastructure.generated.CoreRejectReason;
import io.aeron.CommonContext;
import io.aeron.cluster.client.AeronCluster;
import io.aeron.cluster.client.EgressListener;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import org.agrona.CloseHelper;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.BackoffIdleStrategy;
import org.agrona.concurrent.IdleStrategy;

import java.io.File;
import java.util.function.Function;
import java.util.function.IntSupplier;
import java.util.function.ToIntBiFunction;
import java.util.function.ToIntFunction;

/**
 * What the commands with a key of their own share ({@link CoreQuarantine}, {@link CoreMarketHalt},
 * {@link CoreReferencePrice}): the settings and
 * the refused starts, the media driver, the session to the core, and the names of the core's answers.
 */
final class AdminSession {

    static final int EXIT_OK = 0;
    static final int EXIT_DRIVER = 1;
    static final int EXIT_NO_ANSWER = 3;
    static final int EXIT_CORE_REFUSED = 4;
    static final int EXIT_SETTING_REFUSED = com.openexchange.core.config.RetiredSettings.EXIT_CONFIG;

    /** The session as a command uses it; a test puts a scripted core behind it. */
    interface Link {

        /** True when the frame was taken. */
        boolean offer(DirectBuffer buffer, int length);

        int poll();

        void keepAlive();

        static Link of(final AeronCluster cluster) {
            return new Link() {
                @Override
                public boolean offer(final DirectBuffer buffer, final int length) {
                    return cluster.offer(buffer, 0, length) > 0;
                }

                @Override
                public int poll() {
                    return cluster.pollEgress();
                }

                @Override
                public void keepAlive() {
                    cluster.sendKeepAlive();
                }
            };
        }
    }

    private AdminSession() {
    }

    /** Reads the driver and address settings and runs {@code command} with them; 78 when one is refused. */
    static int fromEnv(final String tool, final ToIntBiFunction<CoreDumpDriver, BridgeConfig> command) {
        final CoreDumpDriver driverChoice;
        final BridgeConfig config;
        try {
            driverChoice = CoreDumpDriver.fromEnv();
            config = BridgeConfig.fromEnv();
        } catch (final IllegalArgumentException e) {
            System.err.println(tool + ": refusing to start: " + e.getMessage());
            return EXIT_SETTING_REFUSED;
        }
        return command.applyAsInt(driverChoice, config);
    }

    /**
     * Connects with the ADMIN credential and runs {@code talk}. {@code embeddedDir} names the embedded driver's directory;
     * {@code lost} gives the exit code when the core could not be reached or was lost on the way.
     */
    static int run(final String tool, final String embeddedDir, final CoreDumpDriver driverChoice, final BridgeConfig config,
                   final Function<String, String> env, final EgressListener listener, final ToIntFunction<Link> talk,
                   final IntSupplier lost) {
        return run(tool, ClusterSessionClass.ADMIN, embeddedDir, driverChoice, config, env, listener, talk, lost);
    }

    /** The same with the credential of {@code sessionClass}. */
    static int run(final String tool, final ClusterSessionClass sessionClass, final String embeddedDir,
                   final CoreDumpDriver driverChoice, final BridgeConfig config, final Function<String, String> env,
                   final EgressListener listener, final ToIntFunction<Link> talk, final IntSupplier lost) {
        final ClusterCredentials credentials;
        try {
            credentials = com.openexchange.core.auth.CoreAuth.requireCredential(env, sessionClass);
        } catch (final IllegalStateException refused) {
            System.err.println(tool + ": refusing to start: " + refused.getMessage());
            return EXIT_SETTING_REFUSED;
        }
        MediaDriver driver = null;
        String aeronDir = driverChoice.aeronDir;
        if (driverChoice.mode == CoreDumpDriver.Mode.EXTERNAL) {
            if (!MediaDriverProbe.active(new File(aeronDir), new CommonContext().driverTimeoutMs())) {
                System.err.println(tool + ": refusing to start: no active media driver at "
                        + CoreDumpDriver.AERON_DIR_ENV + "=" + aeronDir);
                return EXIT_DRIVER;
            }
        } else {
            driver = MediaDriver.launch(new MediaDriver.Context()
                    .aeronDirectoryName("/dev/shm/" + embeddedDir + "-" + ProcessHandle.current().pid())
                    .threadingMode(ThreadingMode.SHARED)
                    .dirDeleteOnStart(true)
                    .dirDeleteOnShutdown(true)
                    .errorHandler(t -> t.printStackTrace(System.err)));
            aeronDir = driver.aeronDirectoryName();
        }
        AeronCluster cluster = null;
        try {
            cluster = AeronCluster.connect(new AeronCluster.Context()
                    .credentialsSupplier(credentials.sessionSupplier())
                    .messageTimeoutNs(java.util.concurrent.TimeUnit.SECONDS.toNanos(8))
                    .aeronDirectoryName(aeronDir)
                    .ingressChannel("aeron:udp?term-length=4m")
                    .ingressEndpoints(config.ingressEndpoints())
                    .egressChannel("aeron:udp?endpoint=" + config.localHost + ":0")
                    .egressListener(listener)
                    .errorHandler(t -> t.printStackTrace(System.err)));
            return talk.applyAsInt(Link.of(cluster));
        } catch (final io.aeron.exceptions.TimeoutException | IllegalStateException e) {
            System.err.println(tool + ": lost the core: " + e.getMessage());
            return lost.getAsInt();
        } finally {
            CloseHelper.quietClose(cluster);
            CloseHelper.quietClose(driver);
        }
    }

    static void offer(final Link link, final DirectBuffer buffer, final int length, final long giveUpWallMs) {
        if (!offerUntil(link, buffer, length, giveUpWallMs)) {
            throw new IllegalStateException("could not send to the core cluster before the deadline");
        }
    }

    /** True once the frame was taken, false when the deadline passed first. */
    static boolean offerUntil(final Link link, final DirectBuffer buffer, final int length, final long giveUpWallMs) {
        final IdleStrategy idle = new BackoffIdleStrategy();
        while (System.currentTimeMillis() <= giveUpWallMs) {
            if (link.offer(buffer, length)) {
                return true;
            }
            link.poll();
            idle.idle();
        }
        return false;
    }

    /** A decimal number above zero, or 0 when {@code value} is not one. */
    static long positive(final String value) {
        if (!value.matches("[0-9]{1,19}")) {
            return 0L;
        }
        try {
            return Long.parseLong(value);
        } catch (final NumberFormatException tooLarge) {
            return 0L;
        }
    }

    static String adminResult(final int raw) {
        for (final AdminResult r : AdminResult.values()) {
            if (r != AdminResult.NULL_VAL && r.value() == raw) {
                return r.name();
            }
        }
        return "UNKNOWN_" + raw;
    }

    static String reason(final int raw) {
        for (final CoreRejectReason r : CoreRejectReason.values()) {
            if (r != CoreRejectReason.NULL_VAL && r.value() == raw) {
                return r.name();
            }
        }
        return "UNKNOWN_" + raw;
    }
}
