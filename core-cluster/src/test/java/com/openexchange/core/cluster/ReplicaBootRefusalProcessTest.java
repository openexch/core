// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import org.junit.After;
import org.junit.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Boot refusals on the production entry point in a child JVM: the exit status and the
 * stderr a process manager sees, and nothing launched (no Aeron directory, no replica state directory).
 * <ul>
 *   <li>{@code CORE_ROLE=replica} with the argument {@code member}: exit 78,
 *       {@code CORE_ROLE=replica conflicts with the argument 'member'}; control: the same alias with the argument
 *       {@code replica} is no conflict and the child reaches the settings (refused there for its missing
 *       {@code CLUSTER_ADDRESSES}, never with the conflict text);</li>
 *   <li>members on non-local hosts without {@code CLUSTER_REPLICA_ADDRESS}: exit 78,
 *       {@code CORE REPLICA BOOT GUARD: CLUSTER_REPLICA_ADDRESS is required when members are not local}, before any
 *       Aeron component; control: local members without the address pass that guard and the child is refused at the
 *       next one (the credential), never with the address text.</li>
 * </ul>
 */
public class ReplicaBootRefusalProcessTest {

    static final String CONFLICT = "CORE_ROLE=replica conflicts with the argument 'member'";
    static final String ADDRESS = "CORE REPLICA BOOT GUARD: CLUSTER_REPLICA_ADDRESS is required when members are not"
            + " local";
    static final String NO_ADDRESSES = "CORE REPLICA BOOT GUARD: CLUSTER_ADDRESSES is required";
    static final String NO_CREDENTIAL = "CORE REPLICA BOOT GUARD: CORE_AUTH_CREDENTIAL";
    static final String REPLICA_CREDENTIAL = "8:REPLICA:" + "88".repeat(32);
    static final long EXIT_MS = 60_000;

    private Path dir;

    @After
    public void cleanUp() throws IOException {
        if (dir != null && Files.exists(dir)) {
            try (Stream<Path> walk = Files.walk(dir)) {
                walk.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
            }
        }
    }

    private Path dir() throws IOException {
        if (dir == null) {
            dir = Files.createTempDirectory("replica-boot-refusal-refusals");
        }
        return dir;
    }

    private Map<String, String> replicaEnv(final String hosts, final boolean credential) throws IOException {
        final Map<String, String> env = new HashMap<>(com.openexchange.core.KitTestSettings.REPLICA);
        env.put("CLUSTER_ADDRESSES", hosts);
        env.put("CLUSTER_PORT_BASE", "9300");
        env.put("CLUSTER_REPLICA_SLOT", "3");
        env.put("AERON_DIR", dir().resolve("aeron-must-not-exist").toString());
        env.put("BASE_DIR", dir().resolve("state-must-not-exist").toString());
        env.put("TRANSPORT_DRIVER_MODE", "embedded");
        env.put("TRANSPORT_IDLE_MODE", "backoff");
        env.put("CLUSTER_PORT_STRIDE", "0");
        if (credential) {
            env.put("CORE_AUTH_CREDENTIAL", REPLICA_CREDENTIAL);
        }
        env.put("CORE_AUTH_KEYS", TestAuth.KEYS);
        return env;
    }

    private void assertNothingLaunched(final ReplicaChild c) throws IOException {
        assertFalse("an Aeron directory was created" + c.tails(), Files.exists(dir().resolve("aeron-must-not-exist")));
        assertFalse("a replica state directory was created" + c.tails(),
                Files.exists(dir().resolve("state-must-not-exist")));
        assertFalse("the replica process started" + c.tails(), c.out().contains("[REPLICA] starting"));
    }

    @Test(timeout = 180_000)
    public void aRoleAliasThatConflictsWithTheArgumentExits78() throws Exception {
        final Map<String, String> env = replicaEnv("localhost,localhost,localhost", true);
        env.put("CORE_ROLE", "replica");
        final ReplicaChild c = ReplicaChild.start(dir(), "role-conflict", env, List.of("member"));
        assertEquals("exit status" + c.tails(), 78, c.awaitExit(EXIT_MS));
        assertTrue("stderr names the conflict" + c.tails(), c.err().contains(CONFLICT));
        assertNothingLaunched(c);
        System.out.println("GREEN role conflict: exit 78, " + ReplicaChild.line(c.err(), CONFLICT));

        // control: the same alias and a matching argument is no conflict; the settings refuse the missing addresses
        final Map<String, String> ctl = new HashMap<>(env);
        ctl.remove("CLUSTER_ADDRESSES");
        final ReplicaChild k = ReplicaChild.start(dir(), "role-match-control", ctl, List.of("replica"));
        assertEquals("control exit status" + k.tails(), 78, k.awaitExit(EXIT_MS));
        assertFalse("the conflict text without a conflict" + k.tails(), k.err().contains("conflicts with the argument"));
        assertTrue("the control reached the settings" + k.tails(), k.err().contains(NO_ADDRESSES));
        System.out.println("NC ROLE_MATCH -> " + ReplicaChild.line(k.err(), NO_ADDRESSES));
    }

    @Test(timeout = 180_000)
    public void nonLocalMembersWithoutAReplicaAddressExit78BeforeAnyAeronComponent() throws Exception {
        final ReplicaChild c = ReplicaChild.start(dir(), "no-replica-address",
                replicaEnv("10.0.0.1,10.0.0.2,10.0.0.3", true), List.of("replica"));
        assertEquals("exit status" + c.tails(), 78, c.awaitExit(EXIT_MS));
        assertTrue("stderr names the precondition" + c.tails(), c.err().contains(ADDRESS));
        assertNothingLaunched(c);
        System.out.println("GREEN replica address: exit 78, " + ReplicaChild.line(c.err(), ADDRESS));

        // control: local members need no address; the next guard (the credential) refuses instead
        final Map<String, String> local = replicaEnv("localhost,localhost,localhost", false);
        local.put("CLUSTER_PORT_STRIDE", "100"); // co-located: the collision guard needs a stride
        final ReplicaChild k = ReplicaChild.start(dir(), "local-members-control", local, List.of("replica"));
        assertEquals("control exit status" + k.tails(), 78, k.awaitExit(EXIT_MS));
        assertFalse("the address text for local members" + k.tails(), k.err().contains("CLUSTER_REPLICA_ADDRESS"));
        assertTrue("the control passed the address guard" + k.tails(), k.err().contains(NO_CREDENTIAL));
        assertNothingLaunched(k);
        System.out.println("NC LOCAL_MEMBERS_NEED_NO_ADDRESS -> " + ReplicaChild.line(k.err(), NO_CREDENTIAL));
    }

    /**
     * The replica's port base, slot, state directory, idle mode, port stride, driver directory, lifecycle bounds and
     * embedded driver client timeouts have no default: each
     * one missing exits 78 with its line, and an environment value and a {@code -D} property that disagree (the driver
     * mode included) exit 78 with the members' text. Nothing is created.
     */
    @Test(timeout = 180_000)
    public void aMissingOrAmbiguousPortBaseSlotOrStateDirExits78() throws Exception {
        final Map<String, String> missing = new java.util.LinkedHashMap<>();
        missing.put("CLUSTER_PORT_BASE", "CORE REPLICA BOOT GUARD: CLUSTER_PORT_BASE is required");
        missing.put("CLUSTER_REPLICA_SLOT", "CORE REPLICA BOOT GUARD: CLUSTER_REPLICA_SLOT is required");
        missing.put("BASE_DIR", "CORE REPLICA BOOT GUARD: BASE_DIR is required");
        missing.put("TRANSPORT_IDLE_MODE", "CORE REPLICA BOOT GUARD: TRANSPORT_IDLE_MODE is required");
        missing.put("CLUSTER_PORT_STRIDE", "CORE REPLICA BOOT GUARD: CLUSTER_PORT_STRIDE is required");
        missing.put("AERON_DIR", "CORE REPLICA BOOT GUARD: AERON_DIR is required");
        // the kit's lifecycle (EngineLifecycle.install) and the embedded driver's client timeouts: no default either
        missing.put("TRANSPORT_EXTERNAL_DRIVER_TIMEOUT_MS", "[Core replica] REFUSED (exit 78): [LIFECYCLE] REFUSED"
                + " TRANSPORT_EXTERNAL_DRIVER_TIMEOUT_MS (or -Dtransport.external.driver.timeout.ms) is required");
        missing.put("ENGINE_SHUTDOWN_TIMEOUT_MS", "[Core replica] REFUSED (exit 78): [LIFECYCLE] REFUSED"
                + " ENGINE_SHUTDOWN_TIMEOUT_MS (or -Dengine.shutdown.timeout.ms) is required");
        missing.put("TRANSPORT_DRIVER_CLIENT_LIVENESS_MS",
                "CORE REPLICA BOOT GUARD: TRANSPORT_DRIVER_CLIENT_LIVENESS_MS is required");
        missing.put("TRANSPORT_DRIVER_PUBLICATION_UNBLOCK_MS",
                "CORE REPLICA BOOT GUARD: TRANSPORT_DRIVER_PUBLICATION_UNBLOCK_MS is required");
        for (final Map.Entry<String, String> row : missing.entrySet()) {
            final Map<String, String> env = replicaEnv("localhost,localhost,localhost", true);
            env.put("CLUSTER_PORT_STRIDE", "100");
            env.remove(row.getKey());
            final ReplicaChild c = ReplicaChild.start(dir(), "missing-" + row.getKey(), env, List.of("replica"));
            assertEquals(row.getKey() + " exit status" + c.tails(), 78, c.awaitExit(EXIT_MS));
            assertTrue(row.getKey() + " names the setting" + c.tails(), c.err().contains(row.getValue()));
            assertNothingLaunched(c);
        }
        final Map<String, String[]> disagree = new java.util.LinkedHashMap<>();
        disagree.put("CLUSTER_PORT_BASE", new String[] {"port.base", "9500"});
        disagree.put("CLUSTER_REPLICA_SLOT", new String[] {"cluster.replica.slot", "4"});
        disagree.put("BASE_DIR", new String[] {"base.dir", "/var/lib/elsewhere"});
        disagree.put("TRANSPORT_DRIVER_MODE", new String[] {"transport.driver.mode", "external"});
        for (final Map.Entry<String, String[]> row : disagree.entrySet()) {
            final Map<String, String> env = replicaEnv("localhost,localhost,localhost", true);
            env.put("CLUSTER_PORT_STRIDE", "100");
            final String property = row.getValue()[0];
            final String other = row.getValue()[1];
            final ReplicaChild c = ReplicaChild.start(dir(), "disagree-" + row.getKey(), env,
                    List.of("-D" + property + "=" + other), List.of("replica"));
            assertEquals(row.getKey() + " exit status" + c.tails(), 78, c.awaitExit(EXIT_MS));
            assertTrue(row.getKey() + " names both" + c.tails(), c.err().contains("CORE REPLICA BOOT GUARD: "
                    + row.getKey() + "='" + env.get(row.getKey()) + "' and -D" + property + "='" + other
                    + "' disagree; set one"));
            assertNothingLaunched(c);
        }
    }

    /**
     * The replica's key table has no default: missing, blank or without a REPLICA key, the real process exits 78 naming
     * {@code CORE_AUTH_KEYS} before any Aeron component, and never prints a secret.
     */
    @Test(timeout = 180_000)
    public void aMissingEmptyOrReplicaLessKeyTableExits78() throws Exception {
        final String secret = "55".repeat(32);
        final Map<String, String> rows = new java.util.LinkedHashMap<>();
        rows.put("missing", null);
        rows.put("blank", " ");
        rows.put("no-replica-key", "5:GATEWAY:" + secret + "::users=*");
        for (final Map.Entry<String, String> row : rows.entrySet()) {
            final Map<String, String> env = replicaEnv("localhost,localhost,localhost", true);
            env.put("CLUSTER_PORT_STRIDE", "100");
            if (row.getValue() == null) {
                env.remove("CORE_AUTH_KEYS");
            } else {
                env.put("CORE_AUTH_KEYS", row.getValue());
            }
            final ReplicaChild c = ReplicaChild.start(dir(), "keys-" + row.getKey(), env, List.of("replica"));
            assertEquals(row.getKey() + " exit status" + c.tails(), 78, c.awaitExit(EXIT_MS));
            final String text = "CORE REPLICA BOOT GUARD: CORE_AUTH_KEYS "
                    + ("no-replica-key".equals(row.getKey()) ? "has no REPLICA key" : "is required");
            assertTrue(row.getKey() + " names the setting" + c.tails(), c.err().contains(text));
            assertFalse("a secret was printed", (c.out() + c.err()).contains(secret));
            assertNothingLaunched(c);
        }
    }

    /**
     * {@code CORE_ROLE} and {@code -Dcore.role} that disagree exit 78 with both named, before any setting is read and
     * nothing created; the argument agrees with the environment, so only the property is the odd one out.
     */
    @Test(timeout = 180_000)
    public void aRoleEnvAndPropertyThatDisagreeExit78() throws Exception {
        final Map<String, String> env = replicaEnv("localhost,localhost,localhost", true);
        env.put("CORE_ROLE", "replica");
        final ReplicaChild c = ReplicaChild.start(dir(), "role-property", env, List.of("-Dcore.role=member"),
                List.of("replica"));
        assertEquals("exit status" + c.tails(), 78, c.awaitExit(EXIT_MS));
        final String text = "CORE_ROLE='replica' and -Dcore.role='member' disagree; set one";
        assertTrue("stderr names both" + c.tails(), c.err().contains(text));
        assertNothingLaunched(c);
        System.out.println("GREEN role property: exit 78, " + ReplicaChild.line(c.err(), text));
    }

    /**
     * An unwritable mismatch dump dir (a regular file at {@code BASE_DIR/mismatch}) is refused at boot with the guard prefix, exit 1,
     * before any Aeron component. Control: the same settings with a writable dir pass that guard (and the child then
     * starts, so it is stopped by the test).
     */
    @Test(timeout = 180_000)
    public void anUnwritableMismatchDirExits1BeforeAnyAeronComponent() throws Exception {
        final Path state = Files.createDirectory(dir().resolve("state"));
        final Path bad = Files.createFile(state.resolve("mismatch"));
        final Map<String, String> env = replicaEnv("localhost,localhost,localhost", true);
        env.put("CLUSTER_PORT_STRIDE", "100");
        env.put("BASE_DIR", state.toString());
        final ReplicaChild c = ReplicaChild.start(dir(), "mismatch-dir", env, List.of("replica"));
        final String text = "CORE REPLICA BOOT GUARD: the mismatch directory is not writable: " + bad;
        // a directory that cannot be written is the state of the host, not a setting: exit 1
        assertEquals("exit status" + c.tails(), 1, c.awaitExit(EXIT_MS));
        assertTrue("stderr names the dir" + c.tails(), c.err().contains(text));
        assertNothingLaunched(c);
        try (Stream<Path> left = Files.list(state)) {
            assertEquals("nothing else in the state directory", List.of(bad), left.toList());
        }
        System.out.println("GREEN mismatch dir: exit 1, " + ReplicaChild.line(c.err(), text));

        // control: a writable dir passes the guard; the child goes on to launch (stopped here)
        final Map<String, String> ok = new HashMap<>(env);
        ok.put("BASE_DIR", dir().resolve("writable-state").toString());
        final ReplicaChild k = ReplicaChild.start(dir(), "mismatch-dir-control", ok, List.of("replica"));
        try {
            k.awaitLine("[REPLICA] starting", EXIT_MS);
            assertFalse("the dir text for a writable dir" + k.tails(), k.err().contains("the mismatch directory is not"));
            assertTrue("the writable dir was created at boot", Files.isDirectory(dir().resolve("writable-state/mismatch")));
            System.out.println("NC WRITABLE_MISMATCH_DIR -> the child passed the guard and started");
        } finally {
            k.destroyForcibly();
        }
    }
}
