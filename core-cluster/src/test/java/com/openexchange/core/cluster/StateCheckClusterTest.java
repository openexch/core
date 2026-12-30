// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.cluster.ClusterPorts;
import com.openexchange.cluster.member.StateCheck;
import com.openexchange.cluster.member.StateCheckRequest;
import com.openexchange.core.cluster.ShadowClusterRig.Client;
import com.openexchange.core.cluster.ShadowClusterRig.Member;
import com.openexchange.core.domain.Asset;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.persistence.ServiceProbe;
import org.junit.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

/**
 * The state check on three real members: asked before one snapshot, the leader and both followers answer one digest for
 * its position, the one the images written there carry. A member that came back from an image answers the same as the
 * others, and a member whose state no log gives answers another one.
 */
public class StateCheckClusterTest {

    private static final int PORT_BASE = 25400;
    private static final Pattern IMAGE_DIGEST =
            Pattern.compile("(?m)^core_snapshot_image_digest\\{producer=\"F(\\d+)\",copy=\"0\"} (\\d+)$");

    private final HttpClient http = HttpClient.newHttpClient();

    @Test(timeout = 600_000)
    public void theMembersAnswerOneDigestAndAChangedMemberAnotherOne() throws Exception {
        try (ShadowClusterRig rig = new ShadowClusterRig(PORT_BASE, "state-check")) {
            for (final Member m : rig.members) {
                final List<Member> others = new ArrayList<>(rig.members);
                others.remove(m);
                m.settings = ShadowProducerRoleTest.producerSettings("SHADOW_PULL_SOURCES",
                        rig.sources(others.toArray(new Member[0])), "SHADOW_PULL_PERIOD_MS", "500");
            }
            rig.bootAll();
            final Member leader = rig.awaitLeader(null);
            rig.adopt(rig.connect(SessionClass.ADMIN, leader));
            final Client tool = rig.connect(SessionClass.TOOL, leader);
            tool.deposits(200);
            ShadowProducerRoleTest.awaitArmed(rig);

            rig.snapshotAll();
            for (final Member m : rig.members) {
                assertEquals("nobody asked member " + m.id, "\"idle\"", field(answer(m), "state"));
            }

            tool.deposits(50);
            final String[] one = measure(rig, leader, "one", true);
            assertEquals("one state: " + String.join(" ", one), one[0], one[1]);
            assertEquals("one state: " + String.join(" ", one), one[0], one[2]);
            awaitImageDigests(rig, leader, one);

            // its term base now comes from its own disk, and its tables were built by a restore
            final Member back = rig.followerOtherThan(leader, null);
            rig.kill(back);
            tool.deposits(50);
            rig.restart(back);
            rig.awaitReady(back, 120_000);
            ShadowProducerRoleTest.awaitArmed(rig);
            tool.deposits(50);
            final String[] restored = measure(rig, leader, "restored", false);
            assertEquals("member " + back.id + " restored one state", restored[leader.id], restored[back.id]);
            assertEquals(restored[0], restored[1]);
            assertEquals(restored[0], restored[2]);
            assertNotEquals("the state moved", one[0], restored[0]);

            ServiceProbe.onServiceThread(back.service, () ->
                    back.service.engine().account(1).deposit(Asset.USD.id(), 1), 10_000);
            final String[] changed = measure(rig, leader, "changed", true);
            final Member other = rig.followerOtherThan(leader, back);
            assertEquals("the two that were not touched", changed[leader.id], changed[other.id]);
            assertNotEquals("one raw unit more on member " + back.id, changed[leader.id], changed[back.id]);
            for (final Member m : rig.members) {
                assertTrue("member " + m.id + " goes on: " + m.halts, m.halts.isEmpty());
            }
        }
    }

    /** All three armed, then one snapshot; the digests by member id. The followers write their images when asked. */
    private String[] measure(final ShadowClusterRig rig, final Member leader, final String id, final boolean write)
            throws Exception {
        for (final Member m : rig.members) {
            final Path file = StateCheckRequest.file(m.clusterDir());
            Files.createDirectories(file.getParent());
            final Path temp = file.resolveSibling(StateCheckRequest.TEMP_FILE_NAME);
            Files.write(temp, new StateCheckRequest(id, ShadowClusterRig.GENESIS, System.currentTimeMillis() + 300_000,
                    StateCheckRequest.MAX_MAX_PAUSE_MS, write && m != leader).encode());
            Files.move(temp, file, StandardCopyOption.ATOMIC_MOVE);
        }
        for (final Member m : rig.members) {
            assertEquals("member " + m.id + ": " + answerTo(rig, m, id, false), "\"armed\"",
                    field(answer(m), "state"));
        }
        final long position = rig.snapshotAll();
        final String[] digests = new String[rig.members.size()];
        for (final Member m : rig.members) {
            final String a = answerTo(rig, m, id, true);
            System.out.println("[TEST] member " + m.id + " " + a);
            assertEquals(a, "\"measured\"", field(a, "state"));
            assertEquals(a, Long.toString(position), field(a, "position"));
            assertEquals(a, m == leader ? "\"leader\"" : "\"follower\"", field(a, "role"));
            if (write || m == leader) {
                assertEquals(a, Boolean.toString(m != leader), field(a, "imageWritten"));
            }
            digests[m.id] = field(a, "digest").replace("\"", "");
        }
        return digests;
    }

    /** {@code core_snapshot_image_digest} of both followers' images, on the page of each follower: a leader pulls none. */
    private void awaitImageDigests(final ShadowClusterRig rig, final Member leader, final String[] digests) {
        for (final Member m : rig.members) {
            if (m == leader) {
                continue;
            }
            final String[] page = {""};
            rig.await(() -> {
                page[0] = ServiceProbe.metrics(m.service);
                int images = 0;
                for (final Matcher i = IMAGE_DIGEST.matcher(page[0]); i.find(); images++) {
                    final int producer = Integer.parseInt(i.group(1));
                    if (producer == leader.id || !digests[producer].equals(i.group(2))) {
                        return false; // an earlier position until the pair of this one is known
                    }
                }
                return images == 2;
            }, 60_000, () -> "the digests " + String.join(" ", digests) + " on the page of member " + m.id + ":\n"
                    + page[0].lines().filter(l -> l.startsWith("core_snapshot_image")).toList());
        }
    }

    /** The answer to {@code id}: the first one, or the one after {@code armed}. */
    private String answerTo(final ShadowClusterRig rig, final Member m, final String id, final boolean last) {
        final String[] seen = {""};
        rig.await(() -> {
            seen[0] = answer(m);
            return field(seen[0], "id").equals('"' + id + '"')
                    && !(last && field(seen[0], "state").equals("\"armed\""));
        }, 60_000, () -> "member " + m.id + "'s answer to " + id + ": " + seen[0]);
        return seen[0];
    }

    private String answer(final Member m) {
        final int port = PORT_BASE + m.id * ClusterPorts.SHARED_HOST_STRIDE + ClusterPorts.NODE_ENDPOINT_OFFSET;
        try {
            final HttpResponse<String> r = http.send(HttpRequest.newBuilder(
                    URI.create("http://localhost:" + port + StateCheck.ROUTE)).build(), HttpResponse.BodyHandlers.ofString());
            assertEquals(r.body(), 200, r.statusCode());
            return r.body();
        } catch (final java.io.IOException | InterruptedException e) {
            throw new AssertionError("member " + m.id + " on port " + port, e);
        }
    }

    private static String field(final String json, final String key) {
        final Matcher m = Pattern.compile("\"" + key + "\":(\"[^\"]*\"|[^,}]*)").matcher(json);
        assertTrue(key + " in " + json, m.find());
        return m.group(1);
    }
}
