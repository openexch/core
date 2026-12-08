// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.SeedFromPeerTool;

/**
 * The core's entry point into the kit's peer seed ({@link SeedFromPeerTool}): {@code describe} on the source member's
 * host, {@code write} on the wiped target member's host with the member stopped. The write presents
 * {@code CORE_AUTH_CREDENTIAL} (class REPLICA, from the environment only; exit 78 otherwise) to the source archive.
 * Exit codes: 0 done, 64 usage, 65 refused, 78 credential setting, 1 I/O, driver or source failure.
 */
public final class SeedFromPeerMain {

    private SeedFromPeerMain() {
    }

    public static void main(final String[] args) {
        com.openexchange.core.config.RetiredSettings.refuseRetired("core-cluster seed from peer");
        System.exit(SeedFromPeerTool.run(args, com.openexchange.core.auth.CoreAuth.POLICY, System.out, System.err,
                System::getenv));
    }
}
