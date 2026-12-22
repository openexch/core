// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.auth;

import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.cluster.auth.ClusterCredentials;
import io.aeron.security.CredentialsSupplier;

/**
 * A final, logic-free shim over the kit's {@link ClusterCredentials} with the core policy,
 * keeping the public surface so the bridge tools, the loadgen, BridgeEndToEndTest and the fixture's
 * CoreProbe compile unchanged. The bytes are the kit's (the same 38 bytes wrote). Removed when moves the
 * probe to the kit class (at the latest).
 */
public final class CoreCredentials {

    public static final int VERSION = ClusterCredentials.VERSION;
    public static final int SECRET_LENGTH = ClusterCredentials.SECRET_LENGTH;
    public static final int ENCODED_LENGTH = ClusterCredentials.ENCODED_LENGTH;
    public static final String ENV = "CORE_AUTH_CREDENTIAL";

    private final ClusterCredentials kit;

    /** Same checks as: a real session class (not UNSET, not NULL_VAL) and a 32-byte secret. */
    public CoreCredentials(final SessionClass sessionClass, final int keyId, final byte[] secret) {
        if (sessionClass == null || sessionClass == SessionClass.UNSET || sessionClass == SessionClass.NULL_VAL) {
            throw new IllegalArgumentException("credentials need a real session class, got " + sessionClass);
        }
        this.kit = new ClusterCredentials(CoreSessionClasses.toKit(sessionClass), keyId, secret);
    }

    private CoreCredentials(final ClusterCredentials kit) {
        this.kit = kit;
    }

    /** Parse {@code keyId:class:secretHex}; class by name (Locale.ROOT) or numeric code. */
    public static CoreCredentials fromSpec(final String spec) {
        return new CoreCredentials(ClusterCredentials.fromSpec(spec));
    }

    /**
     * {@link #fromSpec(String)} with {@code setting} naming the value in a refusal, for example {@code "T1_KEY"}.
     * The kit's message is complete and never carries the value: rethrow it as it stands, without chaining it.
     */
    public static CoreCredentials fromSpec(final String spec, final String setting) {
        return new CoreCredentials(ClusterCredentials.fromSpec(spec, setting));
    }

    /**
     * From the environment variable {@code CORE_AUTH_CREDENTIAL}; null when it is unset or blank.
     *
     * @throws IllegalArgumentException a set {@code -Dcore.auth.credential} (the kit refuses it: it would put the
     *                                  secret on the command line) or a malformed value; never the value in the text
     */
    public static CoreCredentials fromEnvironment() {
        final ClusterCredentials c = ClusterCredentials.fromEnvironment(CoreAuth.POLICY);
        return c == null ? null : new CoreCredentials(c);
    }

    /** Null when the bytes are not a v1 credential frame. */
    public static CoreCredentials decode(final byte[] bytes) {
        final ClusterCredentials c = ClusterCredentials.decode(bytes);
        return c == null ? null : new CoreCredentials(c);
    }

    public byte[] encode() {
        return kit.encode();
    }

    /** Backup queries ({@code ClusterBackup}) only: proves the key through the backup challenge. */
    public CredentialsSupplier backupSupplier() {
        return kit.backupSupplier();
    }

    /** Archive control sessions only: proves the key through the archive challenge. */
    public CredentialsSupplier archiveSupplier() {
        return kit.archiveSupplier();
    }

    /** Normal cluster sessions only: proves the key through the session challenge. */
    public CredentialsSupplier sessionSupplier() {
        return kit.sessionSupplier();
    }

    public SessionClass sessionClass() {
        return CoreSessionClasses.of(kit.classCode());
    }

    public int keyId() {
        return kit.keyId();
    }

    /** Copy. */
    public byte[] secret() {
        return kit.secret();
    }

    /** The kit credential this shim wraps. */
    public ClusterCredentials kit() {
        return kit;
    }
}
