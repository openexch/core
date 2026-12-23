// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.auth.AuthKeyTable;
import com.openexchange.cluster.auth.ClusterCredentials;
import com.openexchange.core.auth.CoreAuth;
import com.openexchange.core.cluster.TestAuth;
import com.openexchange.core.infrastructure.generated.SessionClass;
import org.junit.After;
import org.junit.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * A member's own REPLICA credential ({@code CORE_AUTH_CREDENTIAL}) reaches every session it opens to a peer's archive.
 * {@code ClusterConfig.create} resolves it (required, class REPLICA, a key of {@code CORE_AUTH_KEYS}) and hands it to the
 * member archive's replication client and to the service; every production call of a cluster-kit API that takes a peer
 * archive credential passes that one credential (a source scan of {@code core-cluster/src/main}, one row per call site).
 * The refusals on the real entry point (exit 78, the secret never echoed) are {@code MembershipRefusalProcessTest}'s.
 */
public class MemberPeerCredentialTest {

    /** A state directory the configuration names; these tests never launch anything in it. */
    private static final java.io.File CONFIG_ONLY_DIR =
            new java.io.File(System.getProperty("java.io.tmpdir"), "core-config-test");

    private static final byte[] MEMBER = TestAuth.memberCredentials().archiveSupplier().encodedCredentials();
    /** The replica's own key: a member never presents it. */
    private static final byte[] REPLICA = TestAuth.credentialsOf(SessionClass.REPLICA).archiveSupplier().encodedCredentials();

    @After
    public void tearDown() {
        System.clearProperty(CoreAuth.POLICY.credentialProperty());
    }

    private static ClusterConfig config(final CoreClusteredService service) {
        return config(TestAuth.memberEnv(), service);
    }

    private static ClusterConfig config(final java.util.function.Function<String, String> env,
                                        final CoreClusteredService service) {
        return ClusterConfig.create(env, 0, List.of("localhost"), List.of("localhost"), 29_500, CONFIG_ONLY_DIR,
                service);
    }

    @Test
    public void createHandsTheMemberCredentialToTheReplicationClientAndTheService() {
        final CoreClusteredService service = new CoreClusteredService();
        final ClusterConfig cfg = config(service);
        assertArrayEquals("the config's credential", TestAuth.memberCredentials().encode(), cfg.peerCredentials().encode());
        // the client the member archive opens to a peer's archive for every replication (log catch-up, snapshots)
        assertArrayEquals("the archive's replication client", MEMBER,
                cfg.archiveContext().archiveClientContext().credentialsSupplier().encodedCredentials());
        // the retention floor, the shadow puller (startup and running) and the remote floor: readers ClusterConfig
        // built around it; the service holds the readers, never the credential
        assertNotNull(service.peerArchiveReaders());
        assertArrayEquals("the startup pull's peer credential", MEMBER, startupPullCredential(service));
    }

    /**
     * What the startup pull the service's readers build presents to a source archive. The handle has no accessor
     * (the service cannot reach the credential), so the test reads its private field.
     */
    private static byte[] startupPullCredential(final CoreClusteredService service) {
        final ShadowRestore.StartupPull pull = service.peerArchiveReaders().startupPull(
                com.openexchange.cluster.shadow.ShadowPullSettings.disabled(), "localhost", () -> false, s -> { },
                p -> { });
        try {
            final java.lang.reflect.Field f = ShadowRestore.StartupPull.class.getDeclaredField("credentials");
            f.setAccessible(true);
            return ((io.aeron.security.CredentialsSupplier) f.get(pull)).encodedCredentials();
        } catch (final ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    /**
     * The test members present a REPLICA key of their own, never the replica's: a rig that wired the replica's key into
     * its members would let a member read a peer's archive as the replica (and hide a member credential that is
     * missing), so this fails when the member's credential is the replica's.
     */
    @Test
    public void theTestMembersPresentAKeyOfTheirOwnNotTheReplicas() {
        final CoreClusteredService service = new CoreClusteredService();
        final ClusterConfig cfg = config(service);
        final byte[][] presented = {
                cfg.peerCredentials().archiveSupplier().encodedCredentials(),
                cfg.archiveContext().archiveClientContext().credentialsSupplier().encodedCredentials(),
                startupPullCredential(service),
                ClusterCredentials.fromSpec(com.openexchange.core.KitTestSettings.MEMBER.get("CORE_AUTH_CREDENTIAL"))
                        .archiveSupplier().encodedCredentials(),
        };
        for (final byte[] p : presented) {
            assertFalse("a member presents the replica's key", java.util.Arrays.equals(REPLICA, p));
            assertArrayEquals("the members' own key", MEMBER, p);
        }
        assertTrue("member key " + TestAuth.memberCredentials().keyId() + " vs replica key "
                        + TestAuth.credentialsOf(SessionClass.REPLICA).keyId(),
                TestAuth.memberCredentials().keyId() != TestAuth.credentialsOf(SessionClass.REPLICA).keyId());
    }

    @Test
    public void theMemberRuleRefusesUnsetAnotherClassAndAKeyOutsideTheTable() {
        final AuthKeyTable keys = AuthKeyTable.fromSpec(TestAuth.KEYS, CoreAuth.POLICY);
        final String secret = "ab".repeat(32);
        final String[][] rows = {
                {null, "CORE_AUTH_CREDENTIAL is not set"},
                {"  ", "CORE_AUTH_CREDENTIAL is not set"},
                {"2:TOOL:" + "22".repeat(32), "CORE_AUTH_CREDENTIAL claims class TOOL (keyId 2)"},
                {"99:REPLICA:" + secret, "CORE_AUTH_CREDENTIAL (keyId 99) does not authenticate"},
                {"9:REPLICA:" + secret, "CORE_AUTH_CREDENTIAL (keyId 9) does not authenticate"},
                {"9:REPLICA:" + secret.substring(2), "CORE_AUTH_CREDENTIAL is malformed"},
        };
        for (final String[] row : rows) {
            final Map<String, String> env = new java.util.HashMap<>();
            if (row[0] != null) {
                env.put("CORE_AUTH_CREDENTIAL", row[0]);
            }
            try {
                CoreAuth.requireMemberCredential(env::get, keys);
                fail("accepted " + row[1]);
            } catch (final IllegalArgumentException refused) {
                assertTrue(refused.getMessage(), refused.getMessage().startsWith(row[1]));
                assertFalse("never the secret: " + refused.getMessage(),
                        refused.getMessage().contains(secret.substring(2, 26)));
                assertEquals("no cause that could carry the value", null, refused.getCause());
            }
        }
    }

    /** The value comes from the lookup the caller passes, and only from it. */
    @Test
    public void theMemberRuleUsesTheEnvironmentValue() {
        final AuthKeyTable keys = AuthKeyTable.fromSpec(TestAuth.KEYS, CoreAuth.POLICY);
        assertArrayEquals(TestAuth.memberCredentials().encode(), CoreAuth.requireMemberCredential(TestAuth.memberEnv(), keys).encode());
        final java.util.List<String> asked = new ArrayList<>();
        CoreAuth.requireMemberCredential(name -> {
            asked.add(name);
            return TestAuth.MEMBER_ENV.get(name);
        }, keys);
        assertEquals("the lookup is asked for the environment variable only", List.of("CORE_AUTH_CREDENTIAL"), asked);
    }

    /**
     * A set {@code -Dcore.auth.credential} is refused, whatever its value and even beside a valid environment value:
     * a property puts the secret in the process arguments. The refusal names the property, never the value.
     */
    @Test
    public void aSetCredentialPropertyIsRefusedEvenWithAValidEnvironment() {
        final AuthKeyTable keys = AuthKeyTable.fromSpec(TestAuth.KEYS, CoreAuth.POLICY);
        for (final String value : new String[] {TestAuth.MEMBER_CREDENTIAL, "", "x"}) {
            System.setProperty(CoreAuth.POLICY.credentialProperty(), value);
            try {
                CoreAuth.requireMemberCredential(TestAuth.memberEnv(), keys);
                fail("accepted a set property '" + value + "'");
            } catch (final IllegalArgumentException refused) {
                assertTrue(refused.getMessage(), refused.getMessage().startsWith("-Dcore.auth.credential is set"));
                assertFalse("never the value", refused.getMessage().contains("99".repeat(8)));
                assertEquals(null, refused.getCause());
            }
            try {
                config(new CoreClusteredService());
                fail("ClusterConfig.create accepted a set property");
            } catch (final IllegalArgumentException refused) {
                // the node's settings phase turns this into exit 78 (SettingRefused)
                assertTrue(refused.getMessage(), refused.getMessage().startsWith("-Dcore.auth.credential is set"));
            } finally {
                System.clearProperty(CoreAuth.POLICY.credentialProperty());
            }
        }
    }

    /**
     * The key table is read from {@code CORE_AUTH_KEYS} only: a set {@code -Dcore.auth.keys} is refused beside a valid
     * environment, whatever its value, and the refusal names the property, never a value.
     */
    @Test
    public void aSetKeysPropertyIsRefusedEvenWithAValidEnvironment() {
        final String secret = "a7".repeat(32);
        for (final String value : new String[] {"8:REPLICA:" + secret + "::users=*", "", "x"}) {
            System.setProperty("core.auth.keys", value);
            try {
                config(new CoreClusteredService());
                fail("ClusterConfig.create accepted a set -Dcore.auth.keys '" + value + "'");
            } catch (final IllegalArgumentException refused) {
                // the node's settings phase turns this into exit 78 (SettingRefused)
                assertEquals("-Dcore.auth.keys is set; the core key table is read only from the environment variable"
                        + " CORE_AUTH_KEYS (a system property shows the secrets in the process list): remove the"
                        + " property", refused.getMessage());
                assertFalse(refused.getMessage().contains(secret.substring(0, 16)));
                assertEquals(null, refused.getCause());
            } finally {
                System.clearProperty("core.auth.keys");
            }
        }
    }

    /** A market follows a price sender by its identity: no other key, of any class and in any order, may have it. */
    @Test
    public void aPriceKeySharesItsIdentityWithNoOtherKey() {
        final String secret = "a7".repeat(32);
        final String[][] rows = {
                // the key lines, and the refusal; null: accepted
                {"20:PRICE:%s::users=*;21:PRICE:%s::users=*", null},
                {"20:PRICE:%s:70:users=*;21:PRICE:%s:71:users=*", null},
                {"20:TOOL:%s:70:users=*;21:TOOL:%s:70:users=*;22:PRICE:%s::users=*", null}, // not a price key's identity
                {"20:PRICE:%s:70:users=*;21:PRICE:%s:70:users=*", "keyId 20 (PRICE) and keyId 21 (PRICE) share identity 70"},
                {"20:PRICE:%s::users=*;21:PRICE:%s:20:users=*", "keyId 20 (PRICE) and keyId 21 (PRICE) share identity 20"},
                {"20:PRICE:%s:21:users=*; 21:PRICE:%s::users=*", "keyId 20 (PRICE) and keyId 21 (PRICE) share identity 21"},
                {"20:PRICE:%s:3:users=*", "keyId 3 (BRIDGE) and keyId 20 (PRICE) share identity 3"},
                {"20:PRICE:%s:70:users=*;21:TOOL:%s:70:users=*", "keyId 20 (PRICE) and keyId 21 (TOOL) share identity 70"},
                {"20:PROJECTOR:%s:71:users=*;21:PRICE:%s:70:users=*", null},
                {"20:PROJECTOR:%s:70:users=*;21:PRICE:%s:70:users=*", "keyId 20 (PROJECTOR) and keyId 21 (PRICE) share identity 70"},
                {"20:PRICE:%s:70:users=*;21:PROJECTOR:%s:70:users=*", "keyId 20 (PRICE) and keyId 21 (PROJECTOR) share identity 70"},
                {"20:TOOL:%s:70:users=*;21:TOOL:%s:70:users=*;22:PRICE:%s:70:users=*",
                        "keyId 20 (TOOL) and keyId 22 (PRICE) share identity 70"},
        };
        for (final String[] row : rows) {
            final Map<String, String> env = new java.util.HashMap<>(TestAuth.MEMBER_ENV);
            env.put("CORE_AUTH_KEYS", TestAuth.KEYS + ";" + row[0].replace("%s", secret));
            try {
                config(env::get, new CoreClusteredService());
                assertEquals("accepted: " + row[0], null, row[1]);
            } catch (final IllegalArgumentException refused) {
                // the node's settings phase turns this into exit 78 (SettingRefused)
                assertNotNull(row[0] + ": " + refused.getMessage(), row[1]);
                assertEquals("CORE_AUTH_KEYS " + row[1] + ": a PRICE key needs an identity no other key has, or two"
                        + " senders count as one", refused.getMessage());
                assertEquals(null, refused.getCause());
            }
        }
    }

    /** The table comes from the environment the caller passes: the member's own key authenticates against it. */
    @Test
    public void theKeyTableComesFromTheEnvironment() {
        final CoreClusteredService service = new CoreClusteredService();
        final ClusterConfig cfg = config(service);
        assertArrayEquals(TestAuth.memberCredentials().encode(), cfg.peerCredentials().encode());
        try {
            config(Map.of(CoreAuth.POLICY.credentialEnv(), TestAuth.MEMBER_CREDENTIAL)::get, new CoreClusteredService());
            fail("a member whose environment holds no key table was configured");
        } catch (final IllegalArgumentException refused) {
            // an empty table authenticates nobody, its own credential included
            assertTrue(refused.getMessage(), refused.getMessage().startsWith("CORE_AUTH_CREDENTIAL (keyId 9) does not"
                    + " authenticate"));
        }
    }

    @Test
    public void createRefusesAMemberWithoutItsCredential() {
        try {
            config(name -> null, new CoreClusteredService());
            fail("a member without CORE_AUTH_CREDENTIAL was configured");
        } catch (final IllegalArgumentException refused) {
            // the node's settings phase turns this into exit 78 (SettingRefused)
            assertTrue(refused.getMessage(), refused.getMessage().startsWith("CORE_AUTH_CREDENTIAL is not set"));
        }
    }

    // ------------------------------------------------------------------------------------------- the call sites

    /** A call of a kit API that takes a peer archive credential, and the argument that must carry the member's. */
    private record Site(String file, Pattern call, int argument, String expected, int count) { }

    private static final List<Site> SITES = List.of(
            // the catch-up watchdog's read of the leader's log start (both driver modes)
            new Site("AeronCluster.java", Pattern.compile("\\blifecycle\\.watchQuorum\\("), 2,
                    "clusterConfig.peerCredentials().archiveSupplier()", 2),
            // the peers' log-start read before launch (external driver mode)
            new Site("CoreArchiveBoot.java", Pattern.compile("\\bLogExtent\\.remoteContext\\("), 5,
                    "cfg.peerCredentials().archiveSupplier()", 1),
            // the readers ClusterConfig builds for the service, which never holds the credential: the retention
            // floor's read of the leader's log start, the member's shadow housekeeping (the running puller and the
            // leader's remote floor) and the startup pull (3b) of the shadow restore
            new Site("ClusterConfig.java", Pattern.compile("\\.reportWatermark\\("), 2, "credentials", 1),
            new Site("ClusterConfig.java", Pattern.compile("\\bnew MemberShadowHousekeeping\\("), 12, "credentials", 1),
            new Site("ClusterConfig.java", Pattern.compile("\\bnew ShadowRestore\\.StartupPull\\("), 2, "credentials",
                    1),
            new Site("ClusterConfig.java", Pattern.compile("\\.peerArchiveReaders\\("), 0,
                    "peerArchiveReaders(peerCredentials.archiveSupplier())", 1),
            new Site("MemberShadowHousekeeping.java", Pattern.compile("\\bnew ShadowPuller\\("), 7, "peerCredentials", 1),
            new Site("MemberShadowHousekeeping.java", Pattern.compile("\\bshadow\\.RemoteFloor\\("), 8,
                    "peerCredentials", 1),
            new Site("ShadowRestore.java", Pattern.compile("\\bnew ShadowPuller\\("), 7, "pull.credentials", 1),
            // the bundle capture: the staging archive presents CORE_AUTH_CREDENTIAL (class REPLICA, required)
            new Site("BundleCaptureMain.java", Pattern.compile("\\bBundleCapture\\.run\\("), 2,
                    "com.openexchange.core.auth.CoreAuth.POLICY", 1));

    /** Every kit API that takes a peer archive credential: a call outside {@link #SITES} is an unchecked site. */
    private static final Pattern ANY = Pattern.compile("\\b(watchQuorum|remoteContext|reportWatermark|ShadowPuller|"
            + "RemoteFloor|StagingArchive\\.launch|BundleCapture\\.(run|capture))\\(");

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

    @Test
    public void everyPeerArchiveCallSitePassesTheMemberCredential() throws IOException {
        final List<String> wrong = new ArrayList<>();
        for (final Site s : SITES) {
            final String code = ArchiveLaunchSitesTest.code(Files.readString(persistenceSources().resolve(s.file())));
            final Matcher m = s.call().matcher(code);
            int found = 0;
            while (m.find()) {
                found++;
                final List<String> args = ArchiveLaunchSitesTest.arguments(code, m.end() - 1);
                final String arg = s.argument() < args.size() ? args.get(s.argument()) : "<none>";
                if (!arg.equals(s.expected())) {
                    wrong.add(s.file() + " " + s.call() + " argument " + s.argument() + " is '" + arg + "', not '"
                            + s.expected() + "'");
                }
            }
            if (found != s.count()) {
                wrong.add(s.file() + " " + s.call() + ": " + found + " call(s), the table expects " + s.count());
            }
        }
        assertEquals("every call site presents the member's credential", List.of(), wrong);
    }

    @Test
    public void noProductionCallOfACredentialTakingKitApiIsOutsideTheTable() throws IOException {
        final Map<String, Long> expected = new java.util.TreeMap<>();
        for (final Site s : SITES) {
            // the core's own seams (the housekeeping, the startup pull, the readers' wiring) are rows of the table,
            // not kit calls
            if (!s.call().pattern().contains("MemberShadowHousekeeping") && !s.call().pattern().contains("StartupPull")
                    && !s.call().pattern().contains("peerArchiveReaders")) {
                expected.merge(s.file(), (long)s.count(), Long::sum);
            }
        }
        final Map<String, Long> found = new java.util.TreeMap<>();
        try (java.util.stream.Stream<Path> files = Files.walk(persistenceSources().getParent().getParent())) {
            for (final Path f : files.filter(p -> p.toString().endsWith(".java")).toList()) {
                final String code = ArchiveLaunchSitesTest.code(Files.readString(f));
                final Matcher m = ANY.matcher(code);
                long n = 0;
                while (m.find()) {
                    final String before = code.substring(Math.max(0, m.start() - 40), m.start());
                    // the declarations of AeronCluster's two private watchQuorum helpers are not calls
                    if (before.matches("(?s).*\\b(ConsensusModule|ClusteredMediaDriver)\\s*$")) {
                        continue;
                    }
                    n++;
                }
                if (n > 0) {
                    found.put(f.getFileName().toString(), n);
                }
            }
        }
        // AeronCluster also calls its own two watchQuorum(lifecycle, ...) helpers: two more matches than kit calls
        found.computeIfPresent("AeronCluster.java", (k, v) -> v - 2);
        assertEquals("credential-taking kit calls per file", expected, found);
    }
}
