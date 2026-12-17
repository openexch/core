// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.bridge;

import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.SetMoneyJournalEncoder;
import io.aeron.cluster.client.AeronCluster;
import io.aeron.cluster.client.EgressListener;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import io.aeron.logbuffer.Header;
import org.agrona.CloseHelper;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.BackoffIdleStrategy;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;

import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * Arm or disarm the core's money journal: {@code java -jar core-bridge.jar
 * set-money-journal on|off [--me-epochs list]}.
 *
 * <p>Whether the journal is armed is <b>replicated state</b>, not node configuration — it gates
 * {@code journalSeq}, which is snapshotted. It therefore travels through the log like any other
 * command, which is what stops two replicas disagreeing and what makes a replayed log arm the journal
 * exactly where the original did. This tool is how an operator sends it.</p>
 *
 * <p><b>It verifies.</b> The command produces no egress of its own, so the tool follows it with a
 * {@code QueryFeedPosition} and checks the reported setting before reporting success. A command that
 * was silently dropped — an old engine that does not know the message, a leader that went away between
 * offer and commit — would otherwise look exactly like one that worked.</p>
 *
 * <p>Exit codes: {@code 0} applied and confirmed; {@code 3} no leader / timed out; {@code 4} the
 * engine reported a setting other than the one requested; {@code 64} bad usage.</p>
 */
public final class CoreSetMoneyJournal {

    private static final long OVERALL_TIMEOUT_MS = 30_000;

    private static final int EXIT_OK = 0;
    private static final int EXIT_TIMEOUT = 3;
    private static final int EXIT_NOT_CONFIRMED = 4;
    private static final int EXIT_USAGE = 64;

    private CoreSetMoneyJournal() {
    }

    public static void main(final String[] args) {
        com.openexchange.core.config.RetiredSettings.refuseRetired("core-bridge.jar set-money-journal");
        System.exit(run(args));
    }

    public static int run(final String[] args) {
        final long[] epochs;
        try {
            if (args.length == 0 || !("on".equals(args[0]) || "off".equals(args[0]))) {
                throw new IllegalArgumentException();
            }
            epochs = FeedPositions.parse(args, 1);
        } catch (IllegalArgumentException badArgs) {
            System.err.println("usage: set-money-journal on|off [--me-epochs list]");
            return EXIT_USAGE;
        }
        final var credentials = com.openexchange.core.auth.CoreCredentials.fromEnvironment();
        if (credentials == null || credentials.sessionClass() != com.openexchange.core.infrastructure.generated.SessionClass.ADMIN) {
            System.err.println("set-money-journal requires an ADMIN credential");
            return EXIT_USAGE;
        }
        final boolean enable = "on".equals(args[0]);

        final BridgeConfig config = BridgeConfig.fromEnv();
        final Confirmation confirmation = new Confirmation();

        // Own embedded media driver in its own /dev/shm dir, so this can run alongside the bridge/OMS
        // without touching their drivers. Mirrors CoreDump.
        final MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName("/dev/shm/aeron-aesetjournal-" + ProcessHandle.current().pid())
                .threadingMode(ThreadingMode.SHARED)
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .errorHandler(t -> t.printStackTrace(System.err)));

        boolean offered = false;
        AeronCluster cluster = null;
        try {
            cluster = AeronCluster.connect(new AeronCluster.Context()
                    .credentialsSupplier(credentials.supplier())
                    .messageTimeoutNs(TimeUnit.SECONDS.toNanos(8))
                    .aeronDirectoryName(driver.aeronDirectoryName())
                    .ingressChannel("aeron:udp?term-length=4m")
                    .ingressEndpoints(CoreFeedClient.ingressEndpoints(config.coreClusterAddresses, config.corePortBase))
                    .egressChannel("aeron:udp?endpoint=" + config.localHost + ":0")
                    .egressListener(confirmation)
                    .errorHandler(t -> t.printStackTrace(System.err)));

            final long giveUpWallMs = System.currentTimeMillis() + OVERALL_TIMEOUT_MS;
            final UnsafeBuffer buf = new UnsafeBuffer(new byte[64]);
            final MessageHeaderEncoder header = new MessageHeaderEncoder();

            // Check every requested source before the write. A missing or invalid routed scope fails here.
            confirmation.read(cluster, epochs, giveUpWallMs);
            final SetMoneyJournalEncoder set = new SetMoneyJournalEncoder();
            set.wrapAndApplyHeader(buf, 0, header)
                    .correlationId(confirmation.setCorr)
                    .enabled(enable ? BoolFlag.TRUE : BoolFlag.FALSE);
            offerBlocking(cluster, buf, MessageHeaderEncoder.ENCODED_LENGTH + set.encodedLength(), giveUpWallMs);

            offered = true;
            // Read back through the same session: the query is ordered behind the command in the log,
            // so a report that arrives can only reflect a state at or after it.
            final FeedPositions positions = confirmation.read(cluster, epochs, giveUpWallMs);
            if (!positions.confirms(enable)) {
                System.err.println("set-money-journal: the requested setting was not confirmed on every source");
                return EXIT_NOT_CONFIRMED;
            }
            System.out.println("money journal " + (enable ? "ARMED" : "DISARMED")
                    + " (confirmed, " + positions.jsonFields() + ")");
            return EXIT_OK;
        } catch (final io.aeron.exceptions.TimeoutException | IllegalStateException e) {
            System.err.println("set-money-journal: " + (offered ? "setting UNKNOWN" : "command not sent")
                    + " (" + e.getMessage() + ")");
            return EXIT_TIMEOUT;
        } finally {
            CloseHelper.quietClose(cluster);
            CloseHelper.quietClose(driver);
        }
    }

    private static void offerBlocking(final AeronCluster cluster, final DirectBuffer buffer,
                                      final int length, final long giveUpWallMs) {
        final IdleStrategy idle = new BackoffIdleStrategy();
        while (cluster.offer(buffer, 0, length) < 0) {
            if (System.currentTimeMillis() > giveUpWallMs) {
                throw new IllegalStateException("timed out offering to the core cluster");
            }
            idle.idle();
            cluster.pollEgress();
        }
    }

    /** Each phase uses a new set of correlation ids, so a late preflight cannot confirm a write. */
    private static final class Confirmation implements EgressListener {
        final long setCorr = ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE);
        private FeedPositions positions;

        FeedPositions read(AeronCluster cluster, long[] epochs, long deadline) {
            positions = new FeedPositions(epochs);
            final UnsafeBuffer buffer = new UnsafeBuffer(new byte[64]);
            for (int i = 0; i < positions.count(); i++) {
                offerBlocking(cluster, buffer, positions.encode(buffer, i), deadline);
            }
            final IdleStrategy idle = new BackoffIdleStrategy();
            while (!positions.complete()) {
                if (System.currentTimeMillis() > deadline) {
                    throw new IllegalStateException("feed position read timed out, check --me-epochs");
                }
                idle.idle(cluster.pollEgress());
            }
            return positions;
        }

        @Override
        public void onMessage(final long clusterSessionId, final long timestamp,
                              final DirectBuffer buffer, final int offset, final int length,
                              final Header header) {
            if (positions != null) {
                positions.accept(buffer, offset, length);
            }
        }
    }
}
