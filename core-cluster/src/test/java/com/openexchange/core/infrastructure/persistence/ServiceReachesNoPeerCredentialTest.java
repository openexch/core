// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.member.ShadowRestore;
import com.openexchange.cluster.member.MemberShadowHousekeeping;
import com.openexchange.cluster.shadow.ShadowPullSettings;
import io.aeron.security.CredentialsSupplier;
import org.junit.Test;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * The service cannot reach this member's peer-archive credential. ClusterConfig builds the readers around it
 * ({@link CoreClusteredService.PeerArchiveReaders}); the service passes them their inputs and gets back built
 * objects: the armed pruner, the shadow housekeeping and the startup pull, an opaque handle with no accessor.
 *
 * <p>Two checks: the types (no reader method and no handle accessor carries a credential type; the handle's credential
 * field is private) and a source scan of {@code CoreClusteredService} (comments stripped) for any reach into the
 * credential or into the readers' internals, with a planted control per pattern.</p>
 */
public class ServiceReachesNoPeerCredentialTest {

    /** What CoreClusteredService must never name: a credential, a credential accessor or a reader's internals. */
    private static final Map<String, Pattern> FORBIDDEN = Map.of(
            "credential accessor or field", Pattern.compile("\\.\\s*credentials\\b"),
            "credential type", Pattern.compile("\\b(CredentialsSupplier|ClusterCredentials|CoreCredentials)\\b"),
            "encoded credential", Pattern.compile("\\bencodedCredentials\\b"),
            "the member's credential", Pattern.compile("\\bpeerCredentials\\b"),
            "a reader's construction", Pattern.compile(
                    "\\bnew\\s+(ShadowRestore\\s*\\.\\s*StartupPull|MemberShadowHousekeeping|PeerArchiveReaders)\\s*\\("),
            "a credential-taking kit call", Pattern.compile("\\breportWatermark\\s*\\("),
            "the readers' builder", Pattern.compile("\\bClusterConfig\\s*\\.\\s*peerArchiveReaders\\b"));

    private static Path persistenceSources() {
        Path p = Path.of("").toAbsolutePath();
        while (p != null && !Files.exists(p.resolve("core-cluster").resolve("pom.xml"))) {
            p = p.getParent();
        }
        if (p == null) {
            throw new AssertionError("no repository root above " + Path.of("").toAbsolutePath());
        }
        return p.resolve("core-cluster/src/main/java/com/openexchange/core/infrastructure/persistence");
    }

    private static List<String> hits(final String code) {
        final List<String> out = new ArrayList<>();
        for (final Map.Entry<String, Pattern> e : FORBIDDEN.entrySet()) {
            final Matcher m = e.getValue().matcher(code);
            while (m.find()) {
                final int line = code.substring(0, m.start()).split("\n", -1).length;
                out.add("line " + line + " " + e.getKey() + ": '" + m.group() + "'");
            }
        }
        return out;
    }

    @Test
    public void theServiceSourceNamesNoCredentialAndNoReaderInternals() throws IOException {
        final String code = ArchiveLaunchSitesTest.code(
                Files.readString(persistenceSources().resolve("CoreClusteredService.java")));
        assertEquals("CoreClusteredService reaches the peer-archive credential", List.of(), hits(code));
    }

    /** Each pattern catches its planted reference; a comment naming them is not code. */
    @Test
    public void eachPatternCatchesAPlantedReference() {
        final String[] planted = {
            "x = pull.credentials();",
            "x = pull.credentials;",
            "io.aeron.security.CredentialsSupplier c;",
            "byte[] b = s.encodedCredentials();",
            "use(peerCredentials);",
            "p = new ShadowRestore.StartupPull(a, b, c, d, e, f);",
            "h = new MemberShadowHousekeeping(a);",
            "r = new PeerArchiveReaders() { };",
            "pruner.reportWatermark(a, b, c);",
            "r = ClusterConfig.peerArchiveReaders(c);",
        };
        for (final String p : planted) {
            assertFalse("not caught: " + p, hits(ArchiveLaunchSitesTest.code(p + "\n")).isEmpty());
        }
        assertTrue(hits(ArchiveLaunchSitesTest.code("// pull.credentials() CredentialsSupplier peerCredentials\n"))
                .isEmpty());
        // a nested type of the housekeeping is not the housekeeping's construction
        assertTrue(hits(ArchiveLaunchSitesTest.code("w = new MemberShadowHousekeeping.ProducerWiring(1);\n"))
                .isEmpty());
    }

    @Test
    public void noReaderMethodAndNoHandleAccessorCarriesACredential() throws NoSuchFieldException {
        for (final Method m : CoreClusteredService.PeerArchiveReaders.class.getDeclaredMethods()) {
            assertFalse(m + " returns a credential", CredentialsSupplier.class.isAssignableFrom(m.getReturnType()));
            for (final Class<?> t : m.getParameterTypes()) {
                assertFalse(m + " takes a credential", CredentialsSupplier.class.isAssignableFrom(t));
            }
        }
        for (final Method m : ShadowRestore.StartupPull.class.getDeclaredMethods()) {
            assertFalse(m + " hands out the credential", CredentialsSupplier.class.isAssignableFrom(m.getReturnType()));
        }
        final Field f = ShadowRestore.StartupPull.class.getDeclaredField("credentials");
        assertTrue("the handle's credential field is private", Modifier.isPrivate(f.getModifiers()));
        assertFalse("StartupPull is not a record (a record has a public accessor)",
                ShadowRestore.StartupPull.class.isRecord());
    }

    /**
     * A service without ClusterConfig (no readers) and an enabled startup pull halts the restore with a named
     * refusal, not a NullPointerException; with the pull disabled it runs without readers.
     */
    @Test
    public void anEnabledStartupPullWithoutReadersRefusesByName() {
        final ShadowPullSettings enabled = ShadowPullSettings.parse(
                Map.of(ShadowPullSettings.SOURCES, "localhost:28301")::get, "localhost:28300");
        assertTrue(enabled.enabled());
        final ShadowRestore.Halt halt = assertThrows(ShadowRestore.Halt.class,
                () -> CoreClusteredService.startupPull(null, enabled, "localhost", () -> false, s -> { }, p -> { }));
        assertEquals("FATAL shadow restore: SHADOW_PULL_SOURCES enables the startup pull but this service has no"
                + " peer-archive readers (ClusterConfig.create wires them): a source archive admits no session without"
                + " this member's credential", halt.getMessage());
        final ShadowRestore.StartupPull disabled = CoreClusteredService.startupPull(null,
                ShadowPullSettings.disabled(), "localhost", () -> false, s -> { }, p -> { });
        assertFalse(disabled == null);
        // with readers, the service gets what they built
        final ShadowRestore.StartupPull[] built = new ShadowRestore.StartupPull[1];
        final CoreClusteredService.PeerArchiveReaders readers =
                ClusterConfig.peerArchiveReaders(com.openexchange.core.cluster.TestAuth.memberCredentials().archiveSupplier());
        built[0] = CoreClusteredService.startupPull(readers, enabled, "localhost", () -> false, s -> { }, p -> { });
        assertSame(ShadowRestore.StartupPull.class, built[0].getClass());
    }
}
