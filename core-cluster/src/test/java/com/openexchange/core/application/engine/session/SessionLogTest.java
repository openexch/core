// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.session;

import com.openexchange.cluster.auth.ClusterPrincipal;
import com.openexchange.core.TestClusterTime;
import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.auth.CoreSessionClasses;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.persistence.CoreLogApplier;
import io.aeron.cluster.codecs.CloseReason;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/** What a live member logs about its sessions and about a missing service, and that nobody else does. */
public class SessionLogTest {

    private static final long T = TimeUnit.SECONDS.toMicros(1_700_000_000L); // 2023-11-14T22:13:20Z
    private static final long SECOND = 1_000_000L;

    private final CoreLogApplier applier = TestClusterTime.bound(new CoreLogApplier(() -> fail("config")));
    private final CoreEngine engine = applier.engine();

    private void open(final long id, final SessionClass cls, final long at) {
        applier.onSessionOpen(id, id, at, ClusterPrincipal.anyUser(CoreSessionClasses.toKit(cls), 777_777).encode());
    }

    private void register(final long id, final SessionClass cls, final long identity, final long at) {
        engine.applyRegisterSession(id, 1L, cls, 0, true, 0, identity, 0L, at);
    }

    /** Both services come, the first registers twice, both leave, the gate closes, and they come back. */
    private List<String> story() {
        final PrintStream out = System.out;
        final ByteArrayOutputStream lines = new ByteArrayOutputStream();
        System.setOut(new PrintStream(lines, true));
        try {
            V3Genesis.adopt(engine, T);
            engine.onSessionClose(V3Genesis.FORWARDER_SESSION, T); // the two of the fixture
            engine.onSessionClose(V3Genesis.BRIDGE_SESSION, T);
            open(41, SessionClass.FORWARDER, T);
            register(41, SessionClass.FORWARDER, 7, T);
            register(41, SessionClass.FORWARDER, 7, T);
            open(42, SessionClass.BRIDGE, T);
            register(42, SessionClass.BRIDGE, 8, T);
            open(43, SessionClass.BRIDGE, T);
            register(43, SessionClass.BRIDGE, 8, T);
            applier.onSessionClose(43, 1, T, CloseReason.SERVICE_ACTION);
            applier.onSessionClose(42, 1, T + SECOND, CloseReason.TIMEOUT);
            engine.sweep(T + 6 * SECOND);
            open(44, SessionClass.BRIDGE, T + 7 * SECOND);
            register(44, SessionClass.BRIDGE, 8, T + 7 * SECOND);
            applier.onSessionClose(41, 1, T + 8 * SECOND, CloseReason.CLIENT_ACTION);
            engine.sweep(T + 13 * SECOND);
            applier.onSessionClose(99, 1, T + 14 * SECOND, CloseReason.CLIENT_ACTION); // unknown here
        } finally {
            System.setOut(out);
        }
        return lines.toString().lines().filter(l -> l.contains(" SessionLog - ")).map(l -> l.substring(l.indexOf(" - ") + 3)).toList();
    }

    @Test
    public void aLiveMemberSaysWhoCameWhoLeftAndWhatWasMissing() {
        engine.sessionLog().liveWhen(() -> true);
        final List<String> said = story();
        assertEquals(List.of(
                "SESSION OPEN: session=41 class=FORWARDER",
                "SESSION REGISTERED: session=41 class=FORWARDER identity=7",
                "SESSION OPEN: session=42 class=BRIDGE",
                "SESSION REGISTERED: session=42 class=BRIDGE identity=8",
                "SESSION OPEN: session=43 class=BRIDGE",
                "SESSION REGISTRATION REFUSED: session=43 class=BRIDGE identity=8 reason=DUPLICATE_IDENTITY",
                "SESSION CLOSE: session=43 class=BRIDGE identity=none (not registered) reason=SERVICE_ACTION",
                "SESSION CLOSE: session=42 class=BRIDGE identity=8 reason=TIMEOUT",
                "NO MATCHING: no BRIDGE session is registered since 2023-11-14T22:13:21Z; the global gate is closed until there"
                        + " is one",
                "SESSION OPEN: session=44 class=BRIDGE",
                "SESSION REGISTERED: session=44 class=BRIDGE identity=8",
                said.size() > 11 ? said.get(11) : "too few lines",
                "SESSION CLOSE: session=41 class=FORWARDER identity=7 reason=CLIENT_ACTION",
                "NO MATCHING: no FORWARDER session is registered since 2023-11-14T22:13:28Z; the global gate is closed until there"
                        + " is one"), said);
        assertTrue(said.get(11), said.get(11).startsWith("NO MATCHING is over: a BRIDGE session registered, matching was"
                + " incomplete since 2023-11-14T22:13:21Z; the global gate is "));
        assertTrue("no key id in a line", said.stream().noneMatch(l -> l.contains("777777")));
    }

    @Test
    public void nobodyElseSaysAnything() {
        assertEquals("a replica, a tool", List.of(), story());
    }

    @Test
    public void aMemberSaysNothingUntilItIsLive() {
        engine.sessionLog().liveWhen(() -> engine.getLastLogTime() >= T + 7 * SECOND);
        final List<String> said = story();
        assertTrue(said.toString(), said.size() < 6 && said.get(0).contains("session=44"));
    }
}
