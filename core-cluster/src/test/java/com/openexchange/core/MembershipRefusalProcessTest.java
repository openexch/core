// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core;

import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Stream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * A refused setting on the real entry point: {@code com.openexchange.core.Main member} in a child JVM exits 78 (a
 * refused setting, which the units never restart; deploy/bin/core-launch) with one line naming the setting, and
 * creates nothing: no state directory ({@code BASE_DIR}) and no media driver directory ({@code -Daeron.dir}) exist
 * after it. Each row starts from a member environment that passes every check before the row's setting, then breaks
 * that one setting.
 */
public class MembershipRefusalProcessTest {

    private record Run(int exit, String out, String err, Path dir) { }

    /**
     * One port base for every row: a row refuses before anything binds, and a base per row would exhaust the test port
     * window (fifty bases of {@link TestPorts#BASE_SPAN} ports) once the class has more rows than that.
     */
    private static final int PORT_BASE = TestPorts.base();

    /** Every setting a member reads before launch, valid: each row overrides one. */
    private static Map<String, String> member(final Path dir) {
        final Map<String, String> e = new HashMap<>(KitTestSettings.MEMBER);
        e.put("CLUSTER_NODE", "0");
        e.put("CLUSTER_ADDRESSES", "localhost");
        e.put("CLUSTER_PORT_BASE", String.valueOf(PORT_BASE));
        e.put("CLUSTER_PORT_STRIDE", "0");
        e.put("BASE_DIR", dir.resolve("state").toString());
        e.put("AERON_DIR", dir.resolve("aeron-driver").toString());
        e.put("TRANSPORT_DRIVER_MODE", "embedded");
        e.put("TRANSPORT_IDLE_MODE", "backoff");
        e.put("TRANSPORT_LOG_TERM_LENGTH", "4m");
        e.put("TRANSPORT_LOG_RCV_WINDOW", "2m");
        e.put("TRANSPORT_LOG_SO_RCVBUF", "2m");
        e.put("TRANSPORT_LOG_SO_SNDBUF", "2m");
        e.put("TRANSPORT_SNAPSHOT_TERM_LENGTH", "4m");
        e.put("CLUSTER_TIME_UNIT", "us");
        return e;
    }

    private static Run run(final Function<Path, Map<String, String>> env, final List<String> jvmArgs)
            throws Exception {
        final Path dir = Files.createTempDirectory("core-membership-refusal-");
        final List<String> cmd = new ArrayList<>();
        cmd.add(Paths.get(System.getProperty("java.home"), "bin", "java").toString());
        cmd.addAll(List.of("--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED",
                "--add-opens=java.base/java.nio=ALL-UNNAMED", "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
                "--add-opens=java.base/java.util.zip=ALL-UNNAMED"));
        cmd.add("-Daeron.dir=" + dir.resolve("aeron"));
        cmd.addAll(jvmArgs);
        cmd.addAll(List.of("-cp", System.getProperty("java.class.path"), "com.openexchange.core.Main", "member"));
        final ProcessBuilder pb = new ProcessBuilder(cmd).directory(dir.toFile());
        // A clean child: no engine setting from the developer's shell, then the row's.
        pb.environment().keySet().removeIf(k -> k.startsWith("CORE_") || k.startsWith("ASSETS_")
                || k.startsWith("AE_") || k.startsWith("RCS_") || k.startsWith("SNAPSHOT_") || k.startsWith("CLUSTER_")
                || k.startsWith("TRANSPORT_") || k.startsWith("AERON_") || k.startsWith("BASE_DIR")
                || k.startsWith("JOURNAL_") || k.startsWith("ENGINE_") || k.startsWith("ARCHIVE_"));
        pb.environment().putAll(env.apply(dir));
        final File out = dir.resolve("out.txt").toFile();
        final File err = dir.resolve("err.txt").toFile();
        pb.redirectOutput(out).redirectError(err);
        final Process p = pb.start();
        if (!p.waitFor(60, TimeUnit.SECONDS)) {
            p.destroyForcibly();
            throw new AssertionError("the child did not exit within 60 s: it started instead of refusing; stderr="
                    + Files.readString(err.toPath()));
        }
        return new Run(p.exitValue(), Files.readString(out.toPath()), Files.readString(err.toPath()), dir);
    }

    private static Run run(final Function<Path, Map<String, String>> env) throws Exception {
        return run(env, List.of());
    }

    /** {@link #member} with {@code key} set to {@code value}, or removed when {@code value} is null. */
    private static Function<Path, Map<String, String>> with(final String key, final String value) {
        return dir -> {
            final Map<String, String> e = member(dir);
            if (value == null) {
                e.remove(key);
            } else {
                e.put(key, value);
            }
            return e;
        };
    }

    private static void assertRefused(final Run r, final String line) throws Exception {
        final String all = r.out + r.err;
        assertEquals("exit code; output=" + all, 78, r.exit);
        assertTrue("one refusal line naming the setting: " + all, all.contains(line));
        // nothing started: the child's directory holds its two output files and nothing else (no state directory,
        // no media driver directory under -Daeron.dir)
        try (Stream<Path> entries = Files.list(r.dir)) {
            final List<String> names = entries.map(p -> p.getFileName().toString()).sorted().toList();
            assertEquals("nothing created: " + names + "; output=" + all, List.of("err.txt", "out.txt"), names);
        }
    }

    @Test
    public void aMemberWithoutClusterAddressesExits78() throws Exception {
        assertRefused(run(with("CLUSTER_ADDRESSES", null)),
                "[CLUSTER-MEMBERSHIP] REFUSED CLUSTER_ADDRESSES is required (one host per member)");
    }

    @Test
    public void aMemberWithoutAPortBaseExits78() throws Exception {
        assertRefused(run(with("CLUSTER_PORT_BASE", null)),
                "[CLUSTER-MEMBERSHIP] REFUSED CLUSTER_PORT_BASE is required"
                        + " (the first port of the member's port block)");
    }

    @Test
    public void aMemberWithoutAStateDirectoryExits78() throws Exception {
        assertRefused(run(with("BASE_DIR", null)),
                "[CLUSTER-MEMBERSHIP] REFUSED BASE_DIR is required (the state directory, on disk)");
    }

    @Test
    public void anEnvAndPropertyThatDisagreeExit78() throws Exception {
        assertRefused(run(with("CLUSTER_ADDRESSES", "localhost,localhost"), List.of("-Dnode.id=1")),
                "[CLUSTER-MEMBERSHIP] REFUSED CLUSTER_NODE='0' and -Dnode.id='1' disagree; set one");
    }

    /** A CORE_ variable or core. property the jar does not read refuses the boot, named, its value not printed. */
    @Test
    public void anUnknownSettingUnderTheOwnPrefixesExits78() throws Exception {
        final Run r = run(with("CORE_NODE_PROT", "v4lue"), List.of("-Dcore.rol=member"));
        assertRefused(r, "FATAL: core-cluster.jar refused to start: the environment variable CORE_NODE_PROT and the"
                + " system property core.rol are not a setting of this process");
        assertFalse("the value is not printed", (r.out + r.err).contains("v4lue"));
    }

    @Test
    public void aLifecycleSettingTheKitRefusesExits78() throws Exception {
        assertRefused(run(with("TRANSPORT_EXTERNAL_DRIVER_TIMEOUT_MS", "0")),
                "[Core node] REFUSED (exit 78): [LIFECYCLE] REFUSED TRANSPORT_EXTERNAL_DRIVER_TIMEOUT_MS must be a"
                        + " positive number of milliseconds, got '0'");
    }

    /** A member requires every kit setting ({@code EngineLifecycle.installMember}): none has a default. */
    @Test
    public void anUnsetMemberSettingOfTheKitExits78() throws Exception {
        for (final String key : List.of("ENGINE_SHUTDOWN_TIMEOUT_MS", "ENGINE_QUORUM_WAIT_MS", "ENGINE_REJOIN_WAIT_MS",
                "ENGINE_LEADER_ELECT_WAIT_MS", "ENGINE_CATCHUP_REFUSALS")) {
            assertRefused(run(with(key, null)), "[Core node] REFUSED (exit 78): [LIFECYCLE] REFUSED " + key + " (or -D"
                    + KitTestSettings.property(key) + ") is required");
        }
        for (final String key : List.of("ENGINE_REJOIN_PROBE_TERM_LENGTH", "ENGINE_REJOIN_PROBE_STREAM_ID",
                "RETENTION_FLOOR", "RETENTION_MEMBER_WAIT_MS", "RETENTION_OFFBOX", "RETENTION_OFFBOX_STALE_MS")) {
            assertRefused(run(with(key, null)), "[Core node] REFUSED (exit 78): [LIFECYCLE] REFUSED " + key);
        }
        assertRefused(run(dir -> {
            final Map<String, String> e = member(dir);
            e.put("RETENTION_OFFBOX", "required"); // a hold without an end is not a mode
            e.remove("RETENTION_OFFBOX_MAX_HOLD_BYTES");
            return e;
        }), "[Core node] REFUSED (exit 78): [LIFECYCLE] REFUSED RETENTION_OFFBOX_MAX_HOLD_BYTES");
    }

    /** Before the consensus module exists: the kit's own check of the pair comes after its launch. */
    @Test
    public void aHeartbeatTimeoutNotBelowThePeerWindowExits78() throws Exception {
        // the highest heartbeat timeout, which is the default, and the lowest window: the one pair that reaches this rule
        assertRefused(run(with("ENGINE_REJOIN_PEER_WINDOW_MS", "1000")),
                "[CORE] setting refused: CORE_LEADER_HEARTBEAT_TIMEOUT_MS=1000 must be below"
                        + " ENGINE_REJOIN_PEER_WINDOW_MS (1000)");
    }

    /** Aeron would refuse it while it starts, as an error of its own and with an exit that is started again. */
    @Test
    public void aHeartbeatTimeoutTheConsensusModuleWouldRefuseExits78() throws Exception {
        assertRefused(run(with("CORE_LEADER_HEARTBEAT_TIMEOUT_MS", "2000")),
                "[CORE] setting refused: CORE_LEADER_HEARTBEAT_TIMEOUT_MS=2000 must be at most 1000");
    }

    /** The journal retention settings have no default: each unset one exits 78 naming it. */
    @Test
    public void anUnsetJournalRetentionSettingExits78() throws Exception {
        for (final String key : List.of("JOURNAL_RETENTION_MONEY", "JOURNAL_RETENTION_ORDER",
                "JOURNAL_RETENTION_REQUIRED_READERS_MONEY", "JOURNAL_RETENTION_POLL_MS",
                "JOURNAL_RETENTION_PASS_TIMEOUT_MS", "JOURNAL_RETENTION_ALARM_BYTES", "JOURNAL_RETENTION_STALE_MS")) {
            assertRefused(run(with(key, null)), "[CORE] setting refused: " + key);
        }
    }

    /** A journal retention setting set both ways with two values: the members' agreement check, exit 78. */
    @Test
    public void aJournalRetentionEnvAndPropertyThatDisagreeExit78() throws Exception {
        assertRefused(run(MembershipRefusalProcessTest::member, List.of("-Djournal.retention.order=readers")),
                "[CORE] setting refused: JOURNAL_RETENTION_ORDER='off' and -Djournal.retention.order='readers'"
                        + " disagree; set one");
        assertRefused(run(MembershipRefusalProcessTest::member,
                        List.of("-Djournal.retention.required.readers.money=money-projector,rail")),
                "[CORE] setting refused: JOURNAL_RETENTION_REQUIRED_READERS_MONEY='money-projector' and"
                        + " -Djournal.retention.required.readers.money='money-projector,rail' disagree; set one");
    }

    @Test
    public void anUnsetDriverModeExits78() throws Exception {
        assertRefused(run(with("TRANSPORT_DRIVER_MODE", null)),
                "[CORE] setting refused: TRANSPORT_DRIVER_MODE is required (external|embedded)");
    }

    @Test
    public void anUnknownDriverModeExits78() throws Exception {
        assertRefused(run(with("TRANSPORT_DRIVER_MODE", "shared")),
                "[CORE] setting refused: Invalid TRANSPORT_DRIVER_MODE/transport.driver.mode 'shared'"
                        + " (expected external|embedded)");
    }

    @Test
    public void anUnknownIdleModeExits78() throws Exception {
        assertRefused(run(with("TRANSPORT_IDLE_MODE", "yield")),
                "[CORE] setting refused: Invalid TRANSPORT_IDLE_MODE/transport.idle.mode 'yield'"
                        + " (expected busy_spin|backoff|sleep)");
    }

    @Test
    public void aDriverModeEnvAndPropertyThatDisagreeExit78() throws Exception {
        assertRefused(run(MembershipRefusalProcessTest::member, List.of("-Dtransport.driver.mode=external")),
                "[CORE] setting refused: TRANSPORT_DRIVER_MODE='embedded' and -Dtransport.driver.mode='external'"
                        + " disagree; set one");
    }

    @Test
    public void aRoleEnvAndPropertyThatDisagreeExit78() throws Exception {
        assertRefused(run(with("CORE_ROLE", "member"), List.of("-Dcore.role=replica")),
                "FATAL: core-cluster.jar refused to start: CORE_ROLE='member' and -Dcore.role='replica' disagree;"
                        + " set one");
    }

    @Test
    public void anUnsetIdleModeExits78() throws Exception {
        assertRefused(run(with("TRANSPORT_IDLE_MODE", null)),
                "[CORE] setting refused: TRANSPORT_IDLE_MODE is required (busy_spin|backoff|sleep)");
    }

    @Test
    public void aClientSessionLimitThatIsUnsetOrOutOfRangeExits78() throws Exception {
        assertRefused(run(with("CORE_MAX_CLIENT_SESSIONS", null)),
                "[CORE] setting refused: CORE_MAX_CLIENT_SESSIONS is required (16..1024)");
        assertRefused(run(with("CORE_MAX_CLIENT_SESSIONS", "15")),
                "[CORE] setting refused: CORE_MAX_CLIENT_SESSIONS=15: out of range (16..1024)");
        assertRefused(run(with("CORE_MAX_CLIENT_SESSIONS", "many")),
                "[CORE] setting refused: CORE_MAX_CLIENT_SESSIONS=many: not an integer");
    }

    @Test
    public void anUnsetPortStrideExits78() throws Exception {
        assertRefused(run(with("CLUSTER_PORT_STRIDE", null)),
                "[Core node] REFUSED (exit 78): [LIFECYCLE] REFUSED CLUSTER_PORT_STRIDE (or -Dcluster.port.stride) is"
                        + " required");
    }

    @Test
    public void anUnsetDriverDirectoryExits78() throws Exception {
        assertRefused(run(with("AERON_DIR", null)),
                "[CORE] setting refused: AERON_DIR is required (the media driver directory)");
    }

    @Test
    public void aMtuThatIsNotAnIntegerExits78() throws Exception {
        assertRefused(run(with("TRANSPORT_MTU", "jumbo")), "[CORE] setting refused: TRANSPORT_MTU=jumbo: not an integer");
    }

    /**
     * The money journal's required readers name the money projector and the order journal's the order projector, in
     * every mode: a list without its projector, the kit's {@code none} included, exits 78.
     */
    @Test
    public void aJournalWhoseRequiredReadersOmitItsProjectorExits78() throws Exception {
        assertRefused(run(with("JOURNAL_RETENTION_REQUIRED_READERS_MONEY", "none")),
                "[CORE] setting refused: JOURNAL_RETENTION_REQUIRED_READERS_MONEY=none: the money journal's required"
                        + " readers must include money-projector (the money projector)");
        assertRefused(run(with("JOURNAL_RETENTION_REQUIRED_READERS_MONEY", "rail")),
                "[CORE] setting refused: JOURNAL_RETENTION_REQUIRED_READERS_MONEY=rail: the money journal's required"
                        + " readers must include money-projector (the money projector)");
        assertRefused(run(dir -> {
            final Map<String, String> e = member(dir);
            e.put("JOURNAL_RETENTION_ORDER", "readers");
            e.put("JOURNAL_RETENTION_REQUIRED_READERS_ORDER", "money-projector");
            return e;
        }), "[CORE] setting refused: JOURNAL_RETENTION_REQUIRED_READERS_ORDER=money-projector: the order journal's"
                + " required readers must include oe-projector (the order projector)");
    }

    /** Two keys that would count as one price sender: exit 78 with both key ids and no secret. */
    @Test
    public void twoPriceKeysWithOneIdentityExit78() throws Exception {
        final String secret = "a7".repeat(32);
        final Run r = run(with("CORE_AUTH_KEYS", com.openexchange.core.cluster.TestAuth.KEYS + ";20:PRICE:" + secret
                + ":70:users=*;21:PRICE:" + secret + ":70:users=*"));
        assertRefused(r, "CORE_AUTH_KEYS keyId 20 (PRICE) and keyId 21 (PRICE) share identity 70");
        assertTrue("never a secret", !(r.out + r.err).contains(secret.substring(0, 16)));
    }

    @Test
    public void aBadElectionTimingExits78() throws Exception {
        assertRefused(run(with("CORE_ELECTION_TIMEOUT_MS", "soon")),
                "[CORE] setting refused: CORE_ELECTION_TIMEOUT_MS='soon' is not an integer");
    }

    @Test
    public void aBadOrderJournalSettingExits78() throws Exception {
        assertRefused(run(with("CORE_ORDER_JOURNAL_RING_ALARM_PCT", "many")),
                "[CORE] setting refused: CORE_ORDER_JOURNAL_RING_ALARM_PCT='many' is not an integer");
    }

    @Test
    public void aDisagreeingNodePortExits78() throws Exception {
        assertRefused(run(with("CORE_NODE_PORT", "1")), "[CORE] setting refused: CORE_NODE_PORT");
    }

    @Test
    public void aBadSnapshotTermLengthExits78() throws Exception {
        assertRefused(run(with("TRANSPORT_SNAPSHOT_TERM_LENGTH", "3m")),
                "[CORE] setting refused: TRANSPORT_SNAPSHOT_TERM_LENGTH '3m' is not a term length"
                        + " (a power of two in 64k..1g)");
    }

    @Test
    public void aBadConsensusTermLengthExits78() throws Exception {
        assertRefused(run(with("TRANSPORT_CONSENSUS_TERM_LENGTH", "lots")),
                "CORE BOOT GUARD: TRANSPORT_CONSENSUS_TERM_LENGTH 'lots' is not a size");
    }

    @Test
    public void aBadJournalRetentionExits78() throws Exception {
        assertRefused(run(with("JOURNAL_RETENTION_POLL_MS", "often")),
                "[CORE] setting refused: JOURNAL_RETENTION_POLL_MS");
    }

    @Test
    public void aMalformedAuthKeyTableExits78() throws Exception {
        assertRefused(run(with("CORE_AUTH_KEYS", "not-a-key-table")), "[CORE] setting refused: CORE_AUTH_KEYS");
    }

    /** A member without its own REPLICA credential (what it presents to its peers' archives) is refused. */
    @Test
    public void aMemberWithoutItsCredentialExits78() throws Exception {
        assertRefused(run(with("CORE_AUTH_CREDENTIAL", null)),
                "[CORE] setting refused: CORE_AUTH_CREDENTIAL is not set");
    }

    /**
     * The credential is read from the environment only: a set {@code -Dcore.auth.credential} refuses the boot even
     * beside a valid environment value, and the refusal names the property, never its value.
     */
    @Test
    public void aMemberWithTheCredentialPropertySetExits78() throws Exception {
        final String secret = "9c".repeat(32);
        final Run r = run(MembershipRefusalProcessTest::member, List.of("-Dcore.auth.credential=9:REPLICA:" + secret));
        assertRefused(r, "[CORE] setting refused: -Dcore.auth.credential is set; the client credential is read only"
                + " from the environment variable CORE_AUTH_CREDENTIAL");
        assertNoSecret(r, secret);
    }

    /**
     * The key table is read from the environment only: a set {@code -Dcore.auth.keys} refuses the boot even beside a
     * valid {@code CORE_AUTH_KEYS}, and the refusal names the property, never its value.
     */
    @Test
    public void aMemberWithTheKeysPropertySetExits78() throws Exception {
        final String secret = "7e".repeat(32);
        final Run r = run(MembershipRefusalProcessTest::member, List.of("-Dcore.auth.keys=9:REPLICA:" + secret
                + "::users=*"));
        assertRefused(r, "[CORE] setting refused: -Dcore.auth.keys is set; the core key table is read only from the"
                + " environment variable CORE_AUTH_KEYS");
        assertNoSecret(r, secret);
    }

    @Test
    public void aMemberCredentialOfAnotherClassExits78() throws Exception {
        final String secret = "5a".repeat(32);
        final Run r = run(with("CORE_AUTH_CREDENTIAL", "5:GATEWAY:" + secret));
        assertRefused(r, "[CORE] setting refused: CORE_AUTH_CREDENTIAL claims class GATEWAY (keyId 5)");
        assertNoSecret(r, secret);
    }

    @Test
    public void aMemberCredentialThatIsNotAKeyOfTheTableExits78() throws Exception {
        final String secret = "ab".repeat(32);
        final Run r = run(with("CORE_AUTH_CREDENTIAL", "99:REPLICA:" + secret));
        assertRefused(r, "[CORE] setting refused: CORE_AUTH_CREDENTIAL (keyId 99) does not"
                + " authenticate against this member's CORE_AUTH_KEYS");
        assertNoSecret(r, secret);
    }

    @Test
    public void aMemberCredentialWithTheWrongSecretExits78() throws Exception {
        final String secret = "cd".repeat(32);
        final Run r = run(with("CORE_AUTH_CREDENTIAL", "9:REPLICA:" + secret));
        assertRefused(r, "[CORE] setting refused: CORE_AUTH_CREDENTIAL (keyId 9) does not"
                + " authenticate against this member's CORE_AUTH_KEYS");
        assertNoSecret(r, secret);
    }

    @Test
    public void aMalformedMemberCredentialExits78() throws Exception {
        final String secret = "ef".repeat(31);
        final Run r = run(with("CORE_AUTH_CREDENTIAL", "8:REPLICA:" + secret));
        assertRefused(r, "[CORE] setting refused: CORE_AUTH_CREDENTIAL is malformed");
        assertNoSecret(r, secret);
    }

    private static void assertNoSecret(final Run r, final String secret) {
        final String all = r.out + r.err;
        assertTrue("the refusal never echoes the secret: " + all, !all.contains(secret));
    }

    @Test
    public void acceptingStandbySnapshotsExits78() throws Exception {
        assertRefused(run(MembershipRefusalProcessTest::member,
                        List.of("-Daeron.cluster.accept.standby.snapshots=true")),
                "CORE BOOT GUARD: system property aeron.cluster.accept.standby.snapshots is true");
    }

    /** A REPLICA key and a listed journal reader replay every user's records: one limited to some users exits 78. */
    @Test
    public void anArchiveReaderKeyLimitedToSomeUsersExits78() throws Exception {
        final String keys = com.openexchange.core.cluster.TestAuth.KEYS;
        assertRefused(run(with("CORE_AUTH_KEYS", keys + ";81:REPLICA:" + "ab".repeat(32) + "::users=1")),
                "[CORE] setting refused: CORE_AUTH_KEYS keyId 81 ");
        assertRefused(run(dir -> {
            final Map<String, String> e = member(dir);
            e.put("CORE_AUTH_KEYS", keys + ";82:GATEWAY:" + "cd".repeat(32) + "::users=1");
            e.put("CORE_ARCHIVE_READER_KEY_IDS", "82");
            return e;
        }), "[CORE] setting refused: CORE_ARCHIVE_READER_KEY_IDS keyId 82 ");
    }
}
