// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import org.junit.Test;

import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;

/** A PROJECTOR_POSTGRES_URL that may carry a credential is refused at config time, naming no byte of the URL. */
public class ProjectorConfigUrlCredentialTest {

    static ProjectorConfig config(final String url) {
        return new ProjectorConfig(List.of("localhost:9301"), 10, url, "core", "", true, 9601, "localhost",
                ProjectorConfig.DEFAULT_GAP_UNFILLED_PARK_MS, 1L);
    }

    static void assertRefused(final String url, final String password) {
        final IllegalArgumentException e = assertThrows(url, IllegalArgumentException.class, () -> config(url));
        assertEquals(ProjectorConfig.URL_CREDENTIAL_REFUSAL, e.getMessage());
        assertEquals(null, e.getCause());
        for (int i = 0; i + 4 <= password.length(); i++) {
            final String piece = password.substring(i, i + 4);
            assertFalse(url + ": the refusal carries " + piece, e.getMessage().contains(piece));
        }
    }

    @Test
    public void aUrlThatMayCarryACredentialIsRefused() {
        assertRefused("postgresql://u:Sq7kXw2v@h/db", "Sq7kXw2v");
        assertRefused("jdbc:postgresql://h/db?user=u&password=Sq7kXw2v", "Sq7kXw2v");
        assertRefused("jdbc:postgresql://h/db?user=u&PASSWORD=Sq7kXw2v&ssl=true", "Sq7kXw2v");
        assertRefused("jdbc:postgresql://h/db?sslpassword=Sq7kXw2v", "Sq7kXw2v");
        // forms a masking parser got wrong: a # inside the value, a :// inside the query
        assertRefused("jdbc:postgresql://h/db?password=Sq7k#Xw2v", "Sq7k#Xw2v");
        assertRefused("jdbc:postgresql:db?sslfactoryarg=http://x&password=Sq7kXw2v", "Sq7kXw2v");
        assertRefused("jdbc:postgresql://u:Sq7k@Xw2v@h:5432/db", "Sq7k@Xw2v");
    }

    @Test
    public void aUrlWithoutACredentialIsAcceptedAndKeptAsConfigured() {
        for (final String url : new String[] {
            "jdbc:postgresql://h:5432/db?user=u&ssl=true",
            "jdbc:postgresql://h1:5432,h2:5433/db?targetServerType=primary",
            "jdbc:postgresql://[::1]:5432/db",
            "jdbc:postgresql://localhost:5432/core",
        }) {
            assertEquals(url, config(url).postgresUrl);
        }
    }
}
