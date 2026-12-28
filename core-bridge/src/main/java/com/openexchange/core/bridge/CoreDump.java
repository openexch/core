// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.bridge;

import com.openexchange.core.infrastructure.MediaDriverProbe;
import io.aeron.CommonContext;
import io.aeron.cluster.client.AeronCluster;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import org.agrona.CloseHelper;

import java.io.File;
import java.io.PrintStream;
import java.util.function.Function;

/**
 * CoreDump: a one-shot, READ-ONLY snapshot of the core ledger, printed as a single JSON
 * document on stdout, for the {@code money-check} cutover-soak guardrail (tools repo).
 *
 * <p>It connects an Aeron cluster client and reads every balance and hold in pages ({@link LedgerRead}). What it
 * prints is the ledger as it was at one log position, {@code asOfLogPosition}, also when money moved while it read. The
 * requests change nothing in the core.</p>
 *
 * <p>Output (stdout, exactly one line; balances by user and asset, holds by user and order):</p>
 * <pre>
 * {"balances":[{"userId":..,"assetId":..,"available":..,"locked":..}, ...],
 *  "holds":[{"orderId":..,"userId":..,"assetId":..,"remaining":..}, ...],
 *  "consumePosition":.., "lastAppliedTradeId":.., "journalSeq":.., "asOfLogPosition":.., "ledgerChangedAt":..}
 * </pre>
 * {@code ledgerChangedAt} is the log position of the last entry that changed a balance or a hold. Two dumps with the
 * same one saw no money move between them. It can differ without a movement after a member restarted.
 *
 * <p>Exit codes: {@code 0} = the ledger printed; {@code 3} = 30 s passed without one page (e.g. no core leader);
 * {@code 5} = 30 s passed while pages came, but no round of them settled on one position: read again; {@code 4} = the
 * core refused a page (e.g. a key limited to some users), reported with the core's reason as soon as it arrives, or one
 * user has more than 262144 balances and holds; {@code 1} = the start
 * was refused before any request was sent (a missing or invalid {@code COREDUMP_DRIVER_MODE} / {@code AERON_DIR}, or
 * no active external media driver at {@code AERON_DIR}). Diagnostics go to stderr only, so stdout is
 * always clean JSON for the consumer to parse.</p>
 *
 * <p>The media driver is chosen by {@link CoreDumpDriver}: embedded (its own driver in a per-pid
 * {@code /dev/shm} directory, deleted on exit) or external (the aeronmd at {@code AERON_DIR}).</p>
 *
 * <p>Invoked as {@code java -jar core-bridge.jar dump} (dispatched by {@link BridgeMain}).</p>
 */
public final class CoreDump {

    private static final long OVERALL_TIMEOUT_MS = 30_000;
    static final int EXIT_OK = 0;
    static final int EXIT_TIMEOUT = 3;
    /** Pages came, but the ledger did not settle on one position within the deadline: the caller may read again. */
    static final int EXIT_NOT_SETTLED = 5;
    /** The core refused a request: 4, like {@link CoreOrderDump}. */
    static final int EXIT_CORE_REFUSED = 4;
    /** A refused setting (COREDUMP_DRIVER_MODE, AERON_DIR, the bridge settings): 78, like every engine process. */
    static final int EXIT_SETTING_REFUSED = com.openexchange.core.config.RetiredSettings.EXIT_CONFIG;
    /** The state of the host (no active media driver at AERON_DIR): 1. */
    static final int EXIT_REFUSED = 1;

    private CoreDump() {
    }

    public static void main(final String[] args) {
        com.openexchange.core.config.RetiredSettings.refuseRetired("core-bridge.jar dump");
        System.exit(run(args));
    }

    /**
     * @return process exit code (0 ok, 78 a refused setting, 1 no active driver, 3 timeout, 4 the core refused,
     *         5 not settled). Prints the JSON line to stdout on success.
     */
    public static int run(final String[] args) {
        final CoreDumpDriver driverChoice;
        final BridgeConfig config;
        try {
            driverChoice = CoreDumpDriver.fromEnv();
            config = BridgeConfig.fromEnv();
        } catch (final IllegalArgumentException e) {
            System.err.println("CoreDump: refusing to start: " + e.getMessage());
            return EXIT_SETTING_REFUSED;
        }
        return run(driverChoice, config, System::getenv, MediaDriver::launch, System.out);
    }

    /**
     * The dump on an already chosen driver. {@code env} is the lookup of the tool's credential
     * ({@code CORE_AUTH_CREDENTIAL}: {@code System::getenv} in production). {@code launcher} starts the embedded
     * driver; it is a parameter so a test can see whether one was started (it never is in external mode).
     */
    static int run(final CoreDumpDriver driverChoice, final BridgeConfig config,
                   final Function<String, String> env,
                   final Function<MediaDriver.Context, MediaDriver> launcher, final PrintStream out) {
        final LedgerRead ledger = new LedgerRead();
        // the credential first: unset, malformed or a set -Dcore.auth.credential is a refused setting, before any driver
        final com.openexchange.cluster.auth.ClusterCredentials credentials;
        try {
            credentials = com.openexchange.core.auth.CoreAuth.requireCredential(env);
        } catch (final IllegalStateException refused) {
            System.err.println("CoreDump: refusing to start: " + refused.getMessage());
            return EXIT_SETTING_REFUSED;
        }

        final MediaDriver driver;
        final String aeronDir;
        if (driverChoice.mode == CoreDumpDriver.Mode.EXTERNAL) {
            // Attach to the box's aeronmd; launch nothing. A one-shot tool does not wait for a driver to come up:
            // no active driver at AERON_DIR refuses the start at once (not a snapshot timeout).
            if (!externalDriverActive(driverChoice.aeronDir)) {
                System.err.println("CoreDump: refusing to start: no active media driver at "
                        + CoreDumpDriver.AERON_DIR_ENV + "=" + driverChoice.aeronDir);
                return EXIT_REFUSED;
            }
            driver = null;
            aeronDir = driverChoice.aeronDir;
        } else {
            // Own embedded media driver (SHARED, backoff-idle by nature) in its own /dev/shm dir, so
            // CoreDump can run alongside a bridge or a forwarder without touching its driver.
            driver = launcher.apply(new MediaDriver.Context()
                    .aeronDirectoryName("/dev/shm/aeron-aedump-" + ProcessHandle.current().pid())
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
                    // Ephemeral egress port (never collides with another client on the host). Host is
                    // config.localHost so a cross-host dump reaches the core leader's egress reply;
                    // "localhost" (co-resident default) is only correct when run ON a core node.
                    .egressChannel("aeron:udp?endpoint=" + config.localHost + ":0")
                    .egressListener(ledger)
                    .errorHandler(t -> t.printStackTrace(System.err)));

            switch (ledger.read(cluster, OVERALL_TIMEOUT_MS)) {
                case WHOLE -> {
                    out.println(ledger.toJson());
                    return EXIT_OK;
                }
                case REFUSED -> {
                    System.err.println("CoreDump: " + ledger.refusal());
                    return EXIT_CORE_REFUSED;
                }
                case NOT_SETTLED -> {
                    System.err.println("CoreDump: money moved faster than it could be read for "
                            + OVERALL_TIMEOUT_MS + "ms " + ledger.progress());
                    return EXIT_NOT_SETTLED;
                }
                default -> {
                    System.err.println("CoreDump: no ledger page within " + OVERALL_TIMEOUT_MS + "ms");
                    return EXIT_TIMEOUT;
                }
            }
        } catch (final io.aeron.exceptions.TimeoutException | IllegalStateException e) {
            // No leader reachable / could not send or complete the snapshot within budget: a
            // "no snapshot" condition, not a crash. Same exit code as the poll-loop timeout.
            System.err.println("CoreDump: could not obtain a snapshot within the timeout: " + e.getMessage());
            return EXIT_TIMEOUT;
        } finally {
            CloseHelper.quietClose(cluster);
            CloseHelper.quietClose(driver);
        }
    }

    /** True when the driver at {@code dir} has a cnc.dat with a fresh heartbeat (a dead driver's file is not enough). */
    private static boolean externalDriverActive(final String dir) {
        // not initialised yet, or deleted by a driver restarting on the directory: not active
        return MediaDriverProbe.active(new File(dir), new CommonContext().driverTimeoutMs());
    }
}
