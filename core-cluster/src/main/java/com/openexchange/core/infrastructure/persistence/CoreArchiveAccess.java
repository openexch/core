// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.auth.AuthKeyTable;
import com.openexchange.cluster.auth.ClassAuthorisationService;
import com.openexchange.cluster.auth.ClusterAuthenticator;
import com.openexchange.cluster.auth.ClusterSessionClass;
import io.aeron.archive.codecs.ArchiveIdRequestDecoder;
import io.aeron.archive.codecs.BoundedReplayRequestDecoder;
import io.aeron.archive.codecs.FindLastMatchingRecordingRequestDecoder;
import io.aeron.archive.codecs.KeepAliveRequestDecoder;
import io.aeron.archive.codecs.ListRecordingRequestDecoder;
import io.aeron.archive.codecs.ListRecordingSubscriptionsRequestDecoder;
import io.aeron.archive.codecs.ListRecordingsForUriRequestDecoder;
import io.aeron.archive.codecs.ListRecordingsRequestDecoder;
import io.aeron.archive.codecs.MaxRecordedPositionRequestDecoder;
import io.aeron.archive.codecs.MessageHeaderDecoder;
import io.aeron.archive.codecs.RecordingPositionRequestDecoder;
import io.aeron.archive.codecs.ReplayRequestDecoder;
import io.aeron.archive.codecs.StartPositionRequestDecoder;
import io.aeron.archive.codecs.StopPositionRequestDecoder;
import io.aeron.security.Authenticator;
import io.aeron.security.CredentialsSupplier;
import io.aeron.security.SessionProxy;

import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.LinkedHashSet;

/** Local IPC owner capability and challenge-only remote readers. One instance per archive conductor. */
final class CoreArchiveAccess implements Authenticator {
    private static final int[] READ_ACTIONS = {
        ArchiveIdRequestDecoder.TEMPLATE_ID,
        KeepAliveRequestDecoder.TEMPLATE_ID,
        ReplayRequestDecoder.TEMPLATE_ID,
        BoundedReplayRequestDecoder.TEMPLATE_ID,
        ListRecordingsRequestDecoder.TEMPLATE_ID,
        ListRecordingsForUriRequestDecoder.TEMPLATE_ID,
        ListRecordingRequestDecoder.TEMPLATE_ID,
        ListRecordingSubscriptionsRequestDecoder.TEMPLATE_ID,
        FindLastMatchingRecordingRequestDecoder.TEMPLATE_ID,
        RecordingPositionRequestDecoder.TEMPLATE_ID,
        StartPositionRequestDecoder.TEMPLATE_ID,
        StopPositionRequestDecoder.TEMPLATE_ID,
        MaxRecordedPositionRequestDecoder.TEMPLATE_ID,
    };

    private static final byte[] OWNER = {0, 'o'};
    private final byte[] local = new byte[32];
    private final LinkedHashSet<Long> owners = new LinkedHashSet<>();
    private final java.util.Set<Integer> readers = new java.util.HashSet<>();
    private final ClusterAuthenticator remote;
    private final ClassAuthorisationService rows;

    /**
     * @param keyTable the text {@code keys} was parsed from: the parsed table answers for a key id and lists none
     */
    CoreArchiveAccess(final AuthKeyTable keys, final String keyTable, final String journalReaders) {
        new SecureRandom().nextBytes(local);
        remote = ClusterAuthenticator.forArchive(keys);
        if (journalReaders != null && !journalReaders.isBlank()) {
            for (String field : journalReaders.split(",", -1)) {
                final int id;
                try {
                    id = Integer.parseInt(field.trim());
                } catch (NumberFormatException e) {
                    throw new IllegalArgumentException("Invalid CORE_ARCHIVE_READER_KEY_IDS");
                }
                if (keys.principalOf(id) == null || keys.principalOf(id).sessionClass() != ClusterSessionClass.GATEWAY) {
                    throw new IllegalArgumentException("CORE_ARCHIVE_READER_KEY_IDS requires GATEWAY keys");
                }
                requireEveryUser(keys, id, "CORE_ARCHIVE_READER_KEY_IDS");
                readers.add(id);
            }
        }
        if (keyTable != null) {
            for (String entry : keyTable.split(";")) {
                if (!entry.isBlank()) {
                    final int id = Integer.parseInt(entry.trim().split(":")[0].trim());
                    if (keys.principalOf(id).sessionClass() == ClusterSessionClass.REPLICA) {
                        requireEveryUser(keys, id, "CORE_AUTH_KEYS");
                    }
                }
            }
        }
        final var builder = ClassAuthorisationService.builder();
        for (int action : READ_ACTIONS) {
            builder.allow(ClusterSessionClass.REPLICA, MessageHeaderDecoder.SCHEMA_ID, action);
            builder.allow(ClusterSessionClass.GATEWAY, MessageHeaderDecoder.SCHEMA_ID, action);
        }
        rows = builder.build();
    }

    private static void requireEveryUser(final AuthKeyTable keys, final int id, final String setting) {
        if (!keys.principalOf(id).anyUser()) {
            throw new IllegalArgumentException(setting + " keyId " + id + " is limited to listed users: an archive"
                    + " reader replays every user's records, so its CORE_AUTH_KEYS entry needs users=*");
        }
    }

    CredentialsSupplier owner() {
        return new CredentialsSupplier() {
            public byte[] encodedCredentials() { return local.clone(); }
            public byte[] onChallenge(byte[] bytes) { return new byte[0]; }
        };
    }

    public void onConnectRequest(long id, byte[] hello, long now) {
        owners.remove(id);
        if (MessageDigest.isEqual(local, hello)) {
            remote.onConnectRequest(id, null, now);
            if (owners.size() >= ClusterAuthenticator.DEFAULT_MAX_PENDING) {
                owners.removeFirst();
            }
            owners.add(id);
            return;
        }
        final boolean admitted = hello != null && hello.length == 6 && hello[0] == 2 &&
                (hello[1] == ClusterSessionClass.REPLICA.code() ||
                 (hello[1] == ClusterSessionClass.GATEWAY.code() &&
                  readers.contains(java.nio.ByteBuffer.wrap(hello).order(java.nio.ByteOrder.LITTLE_ENDIAN).getInt(2))));
        remote.onConnectRequest(id, admitted ? hello : null, now);
    }

    public void onConnectedSession(SessionProxy proxy, long now) {
        if (owners.contains(proxy.sessionId())) {
            if (proxy.authenticate(OWNER)) {
                owners.remove(proxy.sessionId());
            }
        } else {
            remote.onConnectedSession(proxy, now);
        }
    }

    public void onChallengeResponse(long id, byte[] proof, long now) {
        owners.remove(id);
        remote.onChallengeResponse(id, proof, now);
    }

    public void onChallengedSession(SessionProxy proxy, long now) {
        remote.onChallengedSession(proxy, now);
    }

    boolean allowed(int protocol, int action, Object type, byte[] principal) {
        return protocol == MessageHeaderDecoder.SCHEMA_ID &&
                (Arrays.equals(OWNER, principal) || rows.isAuthorised(protocol, action, type, principal));
    }
}
