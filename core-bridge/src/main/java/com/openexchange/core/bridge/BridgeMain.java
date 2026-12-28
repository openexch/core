// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.bridge;

import java.util.Arrays;

/**
 * Entry point of the core client tools jar ({@code core-bridge.jar}). The subcommands:
 * <ul>
 *   <li>{@code dump}: read-only ledger snapshot for the money check ({@link CoreDump}: 0 = JSON
 *       printed, 3 = snapshot timeout);</li>
 *   <li>{@code order-dump}: read-only snapshot of every order, the money check's order side, with an ADMIN key
 *       ({@link CoreOrderDump}: 0 = JSON printed, 3 = snapshot timeout, 4 = the core refused it);</li>
 *   <li>{@code set-money-journal on|off}: arm or disarm the money journal through the cluster log
 *       ({@link CoreSetMoneyJournal});</li>
 *   <li>{@code quarantine-order <orderId>} and {@code quarantine-exit <userId> <orderId>}: stop an order and later cancel
 *       it at the matching engine, with an ADMIN key ({@link CoreQuarantine});</li>
 *   <li>{@code market-halt <marketId>} and {@code market-reopen <marketId>}: trip or reset one market's circuit breaker,
 *       with an ADMIN key, and read it back ({@link CoreMarketHalt});</li>
 *   <li>{@code feed-latch-clear} and {@code start-check-pass}: show what stops the feed or a start check, and with the
 *       confirmation printed there clear, skip or pass exactly that, with an ADMIN key ({@link CoreHaltExit});</li>
 *   <li>{@code reference-config}: set one market's reference price settings, with an ADMIN key, and
 *       {@code reference-price}: send one test price, with a PRICE key ({@link CoreReferencePrice}).</li>
 * </ul>
 * The settlement bridge itself is the C++ {@code ct-bridge} (cluster-tools); this jar no longer
 * runs one. A start without a known subcommand prints the usage and exits 64.
 */
public final class BridgeMain {

    static final int EXIT_USAGE = 64;
    static final String USAGE = "usage: java -jar core-bridge.jar dump | order-dump | set-money-journal on|off"
            + " | quarantine-order <orderId> | quarantine-exit <userId> <orderId> [<requestIdHigh>:<requestIdLow>]"
            + " | account-lock <userId> withdrawals|orders|withdrawals,orders UNSETTLED_DEBT|SUSPECTED_ABUSE|OPERATOR"
            + " | account-unlock <userId> <userId again> [withdrawals|orders]"
            + " | market-halt <marketId> | market-reopen <marketId>"
            + " | feed-latch-clear [<confirmation> [--accounts-locked=<user>,<user>|none]] | start-check-pass [<confirmation>]"
            + " | reference-config <marketId> <configVersion> off"
            + " | reference-config <marketId> <configVersion> record <sourceId> <maxAgeUs> <stepBps> <stepConfirm> <maxSkewUs>"
            + " | reference-price <marketId> <sourceId> <price>|none";

    public static void main(final String[] args) {
        // First, for every subcommand: a deployment written for the retired names refuses before any setting is read.
        com.openexchange.core.config.RetiredSettings.refuseRetired("core-bridge.jar");
        System.exit(run(args));
    }

    static int run(final String[] args) {
        if (args.length > 0 && "dump".equals(args[0])) {
            return CoreDump.run(Arrays.copyOfRange(args, 1, args.length));
        }
        if (args.length > 0 && "order-dump".equals(args[0])) {
            return CoreOrderDump.run(Arrays.copyOfRange(args, 1, args.length));
        }
        // The only way to change that setting: it is replicated state,
        // so it travels through the log rather than through a node's environment.
        if (args.length > 0 && "set-money-journal".equals(args[0])) {
            return CoreSetMoneyJournal.run(Arrays.copyOfRange(args, 1, args.length));
        }
        if (args.length > 0 && "quarantine-order".equals(args[0])) {
            return CoreQuarantine.runOrder(Arrays.copyOfRange(args, 1, args.length));
        }
        if (args.length > 0 && "quarantine-exit".equals(args[0])) {
            return CoreQuarantine.runExit(Arrays.copyOfRange(args, 1, args.length));
        }
        if (args.length > 0 && "account-lock".equals(args[0])) {
            return CoreAccountLock.runLock(Arrays.copyOfRange(args, 1, args.length));
        }
        if (args.length > 0 && "account-unlock".equals(args[0])) {
            return CoreAccountLock.runUnlock(Arrays.copyOfRange(args, 1, args.length));
        }
        if (args.length > 0 && "market-halt".equals(args[0])) {
            return CoreMarketHalt.runHalt(Arrays.copyOfRange(args, 1, args.length));
        }
        if (args.length > 0 && "market-reopen".equals(args[0])) {
            return CoreMarketHalt.runReopen(Arrays.copyOfRange(args, 1, args.length));
        }
        if (args.length > 0 && "feed-latch-clear".equals(args[0])) {
            return CoreHaltExit.runFeed(Arrays.copyOfRange(args, 1, args.length));
        }
        if (args.length > 0 && "start-check-pass".equals(args[0])) {
            return CoreHaltExit.runStartCheck(Arrays.copyOfRange(args, 1, args.length));
        }
        if (args.length > 0 && "reference-config".equals(args[0])) {
            return CoreReferencePrice.runConfig(Arrays.copyOfRange(args, 1, args.length));
        }
        if (args.length > 0 && "reference-price".equals(args[0])) {
            return CoreReferencePrice.runPrice(Arrays.copyOfRange(args, 1, args.length));
        }
        System.err.println(USAGE);
        return EXIT_USAGE;
    }

    private BridgeMain() {
    }
}
