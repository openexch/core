// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.session;

import com.openexchange.core.domain.AdminResult;
import com.openexchange.core.infrastructure.Logger;
import com.openexchange.core.infrastructure.generated.SessionClass;

import java.time.Instant;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/**
 * The log lines that say why the exchange closed when nothing matched: who came, who left and which service was missing.
 * Only a member that is live prints them, not one that replays its log after a start, nor a replica or a tool. A line
 * carries no principal: the class, the identity of the registration and the ids.
 */
public final class SessionLog {

    private static final Logger LOG = Logger.getLogger(SessionLog.class);

    private BooleanSupplier live = () -> false;

    /** Set by the member that applies the log; every other user of the engine prints nothing. */
    public void liveWhen(final BooleanSupplier live) {
        this.live = live;
    }

    public void opened(final SessionAuthority a) {
        if (live.getAsBoolean()) {
            LOG.info("SESSION OPEN: session=%d class=%s", a.sessionId(),
                    a.sessionClass() == SessionClass.UNSET ? "unknown until it registers" : a.sessionClass());
        }
    }

    /** A repeat that changes nothing is not told. */
    public void registered(final SessionAuthority a, final long sessionId, final SessionClass asserted, final long identity,
                           final SessionRegistry.Registration r) {
        if (r.result() == AdminResult.DUPLICATE || !live.getAsBoolean()) {
            return;
        }
        final SessionClass cls = a == null ? asserted : a.sessionClass();
        if (r.result() == AdminResult.REJECTED) {
            LOG.warn("SESSION REGISTRATION REFUSED: session=%d class=%s identity=%d reason=%s", sessionId, cls, identity,
                    r.reason());
        } else {
            LOG.info("SESSION REGISTERED: session=%d class=%s identity=%d", sessionId, cls, identity);
        }
    }

    /** Before the session leaves the table. */
    public void closed(final SessionAuthority a, final Object reason) {
        if (live.getAsBoolean()) {
            LOG.info("SESSION CLOSE: session=%d class=%s identity=%s reason=%s", a.sessionId(), a.sessionClass(),
                    a.isRegistered() ? Long.toString(a.identity()) : "none (not registered)", reason);
        }
    }

    public void matchingLost(final int forwarders, final int bridges, final long sinceUs) {
        if (live.getAsBoolean()) {
            LOG.warn("NO MATCHING: no %s session is registered since %s; the global gate is closed until there is one",
                    forwarders > 0 ? "BRIDGE" : bridges > 0 ? "FORWARDER" : "FORWARDER and no BRIDGE", at(sinceUs));
        }
    }

    /** {@code last} is the class whose registration completed the pair. */
    public void matchingBack(final SessionClass last, final long sinceUs, final Object gate, final int reasons) {
        if (live.getAsBoolean()) {
            LOG.warn("NO MATCHING is over: a %s session registered, matching was incomplete since %s; the global gate is %s,"
                    + " reasons 0x%x", last, at(sinceUs), gate, reasons);
        }
    }

    private static Instant at(final long us) {
        return Instant.ofEpochSecond(TimeUnit.MICROSECONDS.toSeconds(us), us % 1_000_000L * 1_000L);
    }
}
