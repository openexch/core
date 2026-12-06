// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;

/** {@link ProjectorConfig#redactUrl}: the PostgreSQL URL as the projector prints it. */
public class ProjectorConfigRedactUrlTest {

    @Test
    public void userinfoIsReplaced() {
        assertEquals("postgresql://***@h/db", ProjectorConfig.redactUrl("postgresql://u:p@h/db"));
        assertEquals("jdbc:postgresql://***@h:5432/db", ProjectorConfig.redactUrl("jdbc:postgresql://u@h:5432/db"));
        // an unencoded @ in the password: everything up to the last @ before the query goes
        assertEquals("postgresql://***@h/db?ssl=true", ProjectorConfig.redactUrl("postgresql://u:p@q@h/db?ssl=true"));
    }

    @Test
    public void passwordQueryValueIsReplaced() {
        assertEquals("jdbc:postgresql://h/db?user=u&password=***&ssl=true",
                ProjectorConfig.redactUrl("jdbc:postgresql://h/db?user=u&password=p&ssl=true"));
        assertEquals("jdbc:postgresql://h/db?PASSWORD=***&sslpassword=***",
                ProjectorConfig.redactUrl("jdbc:postgresql://h/db?PASSWORD=p&sslpassword=k"));
        assertEquals("postgresql://***@h/db?password=***#f",
                ProjectorConfig.redactUrl("postgresql://u:p@h/db?password=p#f"));
    }

    @Test
    public void aUrlWithNeitherIsUnchanged() {
        final String url = "jdbc:postgresql://h1:5432,h2:5433/db?user=u&ssl=true&&x=#f";
        assertSame(url, ProjectorConfig.redactUrl(url));
        final String plain = "jdbc:postgresql://localhost:5432/core_history";
        assertSame(plain, ProjectorConfig.redactUrl(plain));
        assertNull(ProjectorConfig.redactUrl(null));
    }
}
