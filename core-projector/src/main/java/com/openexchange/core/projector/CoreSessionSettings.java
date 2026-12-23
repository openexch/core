// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import com.openexchange.cluster.auth.ClusterCredentials;
import com.openexchange.cluster.auth.ClusterSessionClass;
import com.openexchange.core.auth.CoreAuth;

import java.util.HashSet;
import java.util.Set;
import java.util.function.Function;

/**
 * Where the core cluster is and the key the projector opens its core session with ({@link CoreSession}). Every one is
 * required: a projector that cannot answer a start check leaves the exchange closed, so it refuses to start instead.
 *
 * <p>The session's key is not the archive reader's: {@code CORE_AUTH_CREDENTIAL} reads the members' archives and is
 * excluded from the cluster, {@link #CREDENTIAL_ENV} is a cluster key of class PROJECTOR and reads no archive.</p>
 */
final class CoreSessionSettings {

    static final String INGRESS_ENV = "PROJECTOR_CORE_INGRESS_ENDPOINTS";
    static final String CREDENTIAL_ENV = "PROJECTOR_CORE_SESSION_CREDENTIAL";
    /** Never read: a set property is refused, it would put the secret on the command line. */
    static final String CREDENTIAL_PROPERTY = "projector.core.session.credential";

    /** Aeron's form: {@code memberId=host:port} separated by commas. */
    final String ingressEndpoints;
    final ClusterCredentials credential;

    CoreSessionSettings(final String ingressEndpoints, final ClusterCredentials credential) {
        this.ingressEndpoints = ingressEndpoints;
        this.credential = credential;
    }

    static CoreSessionSettings fromEnv() {
        return from(System::getenv);
    }

    static CoreSessionSettings from(final Function<String, String> env) {
        final String endpoints = env.apply(INGRESS_ENV);
        if (endpoints == null || endpoints.isBlank()) {
            throw new IllegalArgumentException(INGRESS_ENV + " is required (the core members' client endpoints,"
                    + " memberId=host:port separated by commas)");
        }
        final ClusterCredentials credential;
        try {
            credential = ClusterCredentials.requireFrom(env, CREDENTIAL_PROPERTY, CREDENTIAL_ENV,
                    CoreAuth.POLICY.engine(), ClusterSessionClass.PROJECTOR);
        } catch (final IllegalStateException refused) {
            // the kit's message names the setting and at most the keyId; no cause, a trace shows nothing more
            throw new IllegalArgumentException(refused.getMessage());
        }
        return new CoreSessionSettings(checked(endpoints), credential);
    }

    private static String checked(final String raw) {
        final StringBuilder out = new StringBuilder();
        final Set<Integer> members = new HashSet<>();
        for (final String part : raw.split(",", -1)) {
            final String entry = part.trim();
            final int equals = entry.indexOf('=');
            final int colon = entry.lastIndexOf(':');
            int member = -1;
            int port = -1;
            try {
                member = Integer.parseInt(entry.substring(0, Math.max(equals, 0)));
                port = Integer.parseInt(entry.substring(colon + 1));
            } catch (final NumberFormatException malformed) {
                // refused below
            }
            if (equals < 1 || colon <= equals + 1 || member < 0 || port < 1 || port > 65_535 || !members.add(member)) {
                throw new IllegalArgumentException(INGRESS_ENV + "=" + raw
                        + ": not memberId=host:port separated by commas, each member once");
            }
            out.append(out.isEmpty() ? "" : ",").append(entry);
        }
        return out.toString();
    }
}
