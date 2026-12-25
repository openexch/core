// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.auth.CoreAuth;
import com.openexchange.core.auth.CoreCredentials;
import com.openexchange.core.infrastructure.generated.EgressChannelsEncoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.RegisterSessionEncoder;
import com.openexchange.core.infrastructure.generated.SessionClass;
import io.aeron.Publication;
import io.aeron.cluster.client.AeronCluster;
import io.aeron.security.CredentialsSupplier;
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;

import java.util.HexFormat;

/**
 * The test key table (K6 v1) and the client-side helpers every in-process cluster test uses: one key per
 * session class, a TREASURY key scoped to user 7 only, and a RegisterSession encoder. An in-process member gets the
 * table ({@code CORE_AUTH_KEYS}) and its own credential from {@link #memberEnv()}, its environment, so
 * {@code ClusterConfig.create} installs the real authenticator in tests. Neither is ever a system property: the kit
 * refuses both.
 */
public final class TestAuth {

    private static final String SECRET_ADMIN = "11".repeat(32);
    private static final String SECRET_TOOL = "22".repeat(32);
    private static final String SECRET_BRIDGE = "33".repeat(32);
    private static final String SECRET_TREASURY_7 = "44".repeat(32);
    private static final String SECRET_GATEWAY = "55".repeat(32);
    private static final String SECRET_FORWARDER = "66".repeat(32);
    private static final String SECRET_TREASURY_ANY = "77".repeat(32);
    /** The replica's key (class REPLICA = 7, BackupQuery only). */
    private static final String SECRET_REPLICA = "88".repeat(32);
    /** The members' own key (class REPLICA too, but not the replica's: a member never presents the replica's key). */
    private static final String SECRET_MEMBER = "99".repeat(32);

    private static final String SECRET_PROJECTOR = "bb".repeat(32);

    /** keyId:class:secret:identity:users=... (A16: any-user scope is the explicit users=*) */
    public static final String KEYS = String.join(";",
            "1:ADMIN:" + SECRET_ADMIN + "::users=*",
            "2:TOOL:" + SECRET_TOOL + "::users=*",
            "3:BRIDGE:" + SECRET_BRIDGE + "::users=*",
            "4:TREASURY:" + SECRET_TREASURY_7 + ":4:users=7",
            "5:GATEWAY:" + SECRET_GATEWAY + "::users=*",
            "6:FORWARDER:" + SECRET_FORWARDER + "::users=*",
            "7:TREASURY:" + SECRET_TREASURY_ANY + "::users=*",
            "8:REPLICA:" + SECRET_REPLICA + "::users=*",
            "9:REPLICA:" + SECRET_MEMBER + "::users=*",
            "11:PROJECTOR:" + SECRET_PROJECTOR + "::users=*");

    /**
     * The members' own credential ({@code CORE_AUTH_CREDENTIAL}, class REPLICA, a key of {@link #KEYS}): what an
     * in-process member presents to its peers' archives. Key 9, never the replica's key 8: the test members share
     * key 9; a deployment gives each member a key of its own.
     */
    public static final String MEMBER_CREDENTIAL = "9:REPLICA:" + SECRET_MEMBER;

    /**
     * An in-process member's environment: the key table, {@code CORE_AUTH_KEYS}, and its own credential,
     * {@code CORE_AUTH_CREDENTIAL}, and nothing else.
     */
    public static final java.util.Map<String, String> MEMBER_ENV =
            java.util.Map.of(CoreAuth.POLICY.keysEnv(), KEYS, CoreAuth.POLICY.credentialEnv(), MEMBER_CREDENTIAL);

    /** {@link #MEMBER_ENV} as the lookup {@code ClusterConfig.create} takes. */
    public static java.util.function.Function<String, String> memberEnv() {
        return MEMBER_ENV::get;
    }

    /** {@link #MEMBER_CREDENTIAL} as credentials. */
    public static CoreCredentials memberCredentials() {
        return CoreCredentials.fromSpec(MEMBER_CREDENTIAL);
    }

    private TestAuth() {
    }

    public static CredentialsSupplier credentials(final SessionClass sessionClass) {
        return credentialsOf(sessionClass).sessionSupplier();
    }

    /** The TREASURY key scoped to user 7 only (RED-F18). */
    public static CredentialsSupplier treasuryForUser7() {
        return new CoreCredentials(SessionClass.TREASURY, 4, HexFormat.of().parseHex(SECRET_TREASURY_7)).sessionSupplier();
    }

    /** A key the table does not hold. */
    public static CredentialsSupplier unknownKey() {
        return new CoreCredentials(SessionClass.ADMIN, 99, HexFormat.of().parseHex("99".repeat(32))).sessionSupplier();
    }

    /** The right key presented under the wrong class. */
    public static CredentialsSupplier wrongClass() {
        return new CoreCredentials(SessionClass.ADMIN, 2, HexFormat.of().parseHex(SECRET_TOOL)).sessionSupplier();
    }

    public static CoreCredentials credentialsOf(final SessionClass sessionClass) {
        switch (sessionClass) {
            case ADMIN: return new CoreCredentials(sessionClass, 1, HexFormat.of().parseHex(SECRET_ADMIN));
            case TOOL: return new CoreCredentials(sessionClass, 2, HexFormat.of().parseHex(SECRET_TOOL));
            case BRIDGE: return new CoreCredentials(sessionClass, 3, HexFormat.of().parseHex(SECRET_BRIDGE));
            case GATEWAY: return new CoreCredentials(sessionClass, 5, HexFormat.of().parseHex(SECRET_GATEWAY));
            case FORWARDER: return new CoreCredentials(sessionClass, 6, HexFormat.of().parseHex(SECRET_FORWARDER));
            case TREASURY: return new CoreCredentials(sessionClass, 7, HexFormat.of().parseHex(SECRET_TREASURY_ANY));
            case REPLICA: return new CoreCredentials(sessionClass, 8, HexFormat.of().parseHex(SECRET_REPLICA));
            case PROJECTOR: return new CoreCredentials(sessionClass, 11, HexFormat.of().parseHex(SECRET_PROJECTOR));
            default: throw new IllegalArgumentException("no test key for " + sessionClass);
        }
    }

    /** Encode a RegisterSession at offset 0; returns the frame length. */
    public static int encodeRegisterSession(final MutableDirectBuffer buf, final long correlationId,
                                            final SessionClass sessionClass, final boolean resumable,
                                            final boolean acks, final boolean balances, final boolean settlements,
                                            final boolean snapshots, final boolean orders, final boolean dispatch,
                                            final boolean control) {
        return encodeRegisterSession(buf, correlationId, sessionClass, 0L, resumable, acks, balances, settlements, snapshots,
                orders, dispatch, control);
    }

    /** As above with an identity: the core admits one live BRIDGE of each. */
    public static int encodeRegisterSession(final MutableDirectBuffer buf, final long correlationId,
                                            final SessionClass sessionClass, final long identity, final boolean resumable,
                                            final boolean acks, final boolean balances, final boolean settlements,
                                            final boolean snapshots, final boolean orders, final boolean dispatch,
                                            final boolean control) {
        final RegisterSessionEncoder e = new RegisterSessionEncoder().wrapAndApplyHeader(buf, 0, new MessageHeaderEncoder())
                .correlationId(correlationId).sessionClass(sessionClass).readerKind((short) 0)
                .resumable(resumable ? com.openexchange.core.infrastructure.generated.BoolFlag.TRUE
                        : com.openexchange.core.infrastructure.generated.BoolFlag.FALSE)
                .identity(identity).sourceEpoch(0L);
        final EgressChannelsEncoder ch = e.channels().clear();
        ch.acks(acks).balances(balances).settlements(settlements).snapshots(snapshots).orders(orders).dispatch(dispatch)
                .control(control);
        return MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength();
    }

    /** Offer a resumable RegisterSession for {@code sessionClass} with every channel, blocking until accepted. */
    public static void register(final AeronCluster client, final SessionClass sessionClass) {
        final UnsafeBuffer buf = new UnsafeBuffer(new byte[128]);
        final int length = encodeRegisterSession(buf, 0x8E6L, sessionClass, true, true, true, true, true, true, true, true);
        final long deadline = System.currentTimeMillis() + 10_000;
        while (true) {
            final long result = client.offer(buf, 0, length);
            if (result > 0) {
                return;
            }
            if (result == Publication.CLOSED || result == Publication.MAX_POSITION_EXCEEDED) {
                throw new IllegalStateException("RegisterSession offer failed terminally: " + result);
            }
            if (System.currentTimeMillis() > deadline) {
                throw new IllegalStateException("RegisterSession not accepted within 10s");
            }
            Thread.onSpinWait();
        }
    }
}
