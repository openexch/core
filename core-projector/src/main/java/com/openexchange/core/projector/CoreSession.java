// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import com.openexchange.core.infrastructure.generated.AdminAckDecoder;
import com.openexchange.core.infrastructure.generated.AdminResult;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.RegisterSessionEncoder;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.generated.StartCheckPart;
import com.openexchange.core.infrastructure.generated.StartCheckReportEncoder;
import com.openexchange.core.infrastructure.generated.StartCheckStateDecoder;
import io.aeron.Publication;
import io.aeron.cluster.client.AeronCluster;
import io.aeron.cluster.client.EgressListener;
import io.aeron.logbuffer.Header;
import org.agrona.CloseHelper;
import org.agrona.DirectBuffer;
import org.agrona.ErrorHandler;
import org.agrona.concurrent.UnsafeBuffer;

import java.util.Arrays;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

/**
 * The projector's session with the core: the money database's answer to a start check.
 *
 * <p>After a stop of the whole core the exchange stays closed until it is known that the core holds everything the
 * money database holds. The core announces its open checks (StartCheckState); while there is one, this session reports
 * once a second, for every open check, the highest journalSeq the database holds with a record time before the check's
 * time. The core judges.</p>
 *
 * <p>Independent of the projection, both ways. It has a thread of its own, so a core that is away never holds up the
 * projector; and it answers while the projector is parked, because a core that lost the end of its log writes journal
 * numbers the database already holds, which is what parks it. The database is read on a third thread, so a database that
 * hangs does not cost the session. A read that fails, or a history that cannot answer, reports nothing: the check then
 * stays open and names the money part.</p>
 */
final class CoreSession implements Runnable, EgressListener {

    /** The database's answers, one for each time; see {@link PostgresMoneyJournalStore#highestBefore}. */
    interface MoneyDatabase {
        long[] highestBefore(long[] timesUs) throws Exception;
    }

    static final long REPORT_INTERVAL_NS = TimeUnit.SECONDS.toNanos(1);
    private static final long RECONNECT_MS = 1_000;
    private static final long KEEPALIVE_NS = TimeUnit.SECONDS.toNanos(1);
    /** The registration is sent again when it is not answered within this. */
    private static final long REGISTER_NS = TimeUnit.SECONDS.toNanos(5);
    private static final long IDLE_NS = TimeUnit.MILLISECONDS.toNanos(1);
    /** The core's limits, which the wire states: the entries of one report. */
    private static final int MAX_CHECKS = 8;

    private final CoreSessionSettings settings;
    private final String localHost;
    private final String aeronDirectoryName;
    private final ProjectorState state;
    private final MoneyDatabase database;
    private final ErrorHandler aeronErrorHandler;
    private final ExecutorService reader = Executors.newSingleThreadExecutor(r -> {
        final Thread t = new Thread(r, "money-projector-check");
        t.setDaemon(true);
        return t;
    });

    private final UnsafeBuffer buffer = new UnsafeBuffer(new byte[512]);
    private final MessageHeaderEncoder headerEncoder = new MessageHeaderEncoder();
    private final RegisterSessionEncoder registerEncoder = new RegisterSessionEncoder();
    private final StartCheckReportEncoder reportEncoder = new StartCheckReportEncoder();
    private final MessageHeaderDecoder headerDecoder = new MessageHeaderDecoder();
    private final StartCheckStateDecoder stateDecoder = new StartCheckStateDecoder();
    private final AdminAckDecoder ackDecoder = new AdminAckDecoder();

    private volatile boolean running = true;
    private AeronCluster cluster;
    private long nextKeepAliveNs;
    private boolean registered;
    private long nextRegisterNs;
    /** The core refused the registration: the session is closed and opened again. */
    private String refused;

    /** The open checks as the core announced them last, oldest first. */
    private Checks open = Checks.NONE;
    private long nextReportNs;
    /** The read in progress and the checks it is for; null when none is. */
    private Future<long[]> reading;
    private Checks readingFor = Checks.NONE;
    private long reports;
    private String lastProblem = "";

    private record Checks(long[] terms, long[] timesUs) {
        static final Checks NONE = new Checks(new long[0], new long[0]);

        boolean isEmpty() {
            return terms.length == 0;
        }

        boolean same(final Checks other) {
            return Arrays.equals(terms, other.terms) && Arrays.equals(timesUs, other.timesUs);
        }
    }

    CoreSession(final CoreSessionSettings settings, final String localHost, final String aeronDirectoryName,
                final ProjectorState state, final MoneyDatabase database, final ErrorHandler aeronErrorHandler) {
        this.settings = settings;
        this.localHost = localHost;
        this.aeronDirectoryName = aeronDirectoryName;
        this.state = state;
        this.database = database;
        this.aeronErrorHandler = aeronErrorHandler;
    }

    void stop() {
        running = false;
        reader.shutdownNow();
    }

    @Override
    public void run() {
        while (running) {
            try {
                connect();
                while (running && refused == null && !cluster.isClosed()) {
                    if (duty(System.nanoTime()) == 0) {
                        LockSupport.parkNanos(IDLE_NS);
                    }
                }
                problem(refused != null ? refused : "the core closed the session");
            } catch (final Exception e) {
                // the core is away, elects, or refuses the key: the message names no secret (the kit's rule)
                problem(e.getClass().getSimpleName() + ": " + e.getMessage());
            } finally {
                disconnected();
            }
            if (running) {
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(RECONNECT_MS));
            }
        }
        System.out.println("[PROJECTOR] core session stopped");
    }

    private void connect() {
        final AeronCluster.Context context = new AeronCluster.Context()
                .credentialsSupplier(settings.credential.sessionSupplier())
                .aeronDirectoryName(aeronDirectoryName)
                .ingressChannel("aeron:udp?term-length=64k")
                .ingressEndpoints(settings.ingressEndpoints)
                // the core's answers come back to an address of ours, as the archives' do; a port the kernel picks
                .egressChannel("aeron:udp?endpoint=" + localHost + ":0")
                .egressListener(this);
        if (aeronErrorHandler != null) {
            context.errorHandler(aeronErrorHandler);
        }
        cluster = AeronCluster.connect(context);
        registered = false;
        refused = null;
        nextRegisterNs = System.nanoTime();
        nextKeepAliveNs = System.nanoTime() + KEEPALIVE_NS;
    }

    private void disconnected() {
        state.coreConnected = false;
        open = Checks.NONE; // the core tells them again at the next registration
        state.startChecksOpen = 0;
        CloseHelper.quietClose(cluster);
        cluster = null;
    }

    /** One line for each new cause, not one a second while the core is away. */
    private void problem(final String what) {
        if (running && !what.equals(lastProblem)) {
            lastProblem = what;
            System.err.println("[PROJECTOR] no core session: " + what + " - trying again every second; the projection"
                    + " goes on, a start check waits for the money part");
        }
    }

    private int duty(final long nowNs) {
        int work = cluster.pollEgress();
        if (nowNs - nextKeepAliveNs >= 0) {
            cluster.sendKeepAlive();
            nextKeepAliveNs = nowNs + KEEPALIVE_NS;
        }
        if (!registered && nowNs - nextRegisterNs >= 0 && offer(encodeRegister())) {
            nextRegisterNs = nowNs + REGISTER_NS;
            work++;
        }
        if (reading != null && reading.isDone()) {
            answer();
            work++;
        }
        if (reading == null && !open.isEmpty() && nowNs - nextReportNs >= 0) {
            nextReportNs = nowNs + REPORT_INTERVAL_NS;
            final Checks checks = open;
            readingFor = checks;
            reading = reader.submit(() -> database.highestBefore(checks.timesUs));
            work++;
        }
        return work;
    }

    /** Sends the finished read, unless it failed, cannot tell, or is for checks that are no longer the open ones. */
    private void answer() {
        final Future<long[]> done = reading;
        reading = null;
        final long[] values;
        try {
            values = done.get();
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
        } catch (final ExecutionException e) {
            state.startCheckReadFailures++;
            unanswered("the money database could not be read: " + e.getCause());
            return;
        }
        if (!readingFor.same(open)) {
            nextReportNs = System.nanoTime(); // the checks changed during the read: read again for these
            return;
        }
        for (final long value : values) {
            if (value == PostgresMoneyJournalStore.CANNOT_TELL) {
                state.startCheckReadFailures++;
                unanswered("retention deleted movements from after a check, so the database cannot tell what it held"
                        + " before it: the operator passes the money part");
                return;
            }
        }
        if (offer(encodeReport(values))) {
            state.startCheckReports++;
            lastUnanswered = "";
            if (++reports == 1) {
                System.out.println("[PROJECTOR] start check: answering " + open.terms.length + " open check(s), newest term="
                        + open.terms[open.terms.length - 1] + " with the money database at journalSeq="
                        + values[values.length - 1]);
            }
        }
    }

    private String lastUnanswered = "";

    private void unanswered(final String why) {
        if (!why.equals(lastUnanswered)) {
            lastUnanswered = why;
            System.err.println("[PROJECTOR] start check NOT ANSWERED, the exchange stays closed: " + why);
        }
    }

    /** One attempt. Back pressure or an election: the next second's attempt sends it. */
    private boolean offer(final int length) {
        final long result = cluster.offer(buffer, 0, length);
        if (result == Publication.CLOSED || result == Publication.MAX_POSITION_EXCEEDED) {
            throw new IllegalStateException("core ingress " + Publication.errorString(result));
        }
        return result > 0;
    }

    private int encodeRegister() {
        registerEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
                .correlationId(1L)
                .sessionClass(SessionClass.PROJECTOR)
                .readerKind((short) 0)
                .resumable(BoolFlag.TRUE) // a lost session is opened again; the core admits no other
                .identity(0L)
                .sourceEpoch(0L);
        registerEncoder.channels().clear().control(true);
        return MessageHeaderEncoder.ENCODED_LENGTH + registerEncoder.encodedLength();
    }

    private int encodeReport(final long[] values) {
        reportEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder).correlationId(0L).part(StartCheckPart.MONEY);
        final StartCheckReportEncoder.ChecksEncoder checks = reportEncoder.checksCount(values.length);
        for (int i = 0; i < values.length; i++) {
            checks.next().term(open.terms[i]).checkTimeUs(open.timesUs[i]).value(values[i]);
        }
        return MessageHeaderEncoder.ENCODED_LENGTH + reportEncoder.encodedLength();
    }

    /** What the leader knows of a session's channels ends with its term: register again, which also asks for the state. */
    @Override
    public void onNewLeader(final long clusterSessionId, final long leadershipTermId, final int leaderMemberId,
                            final String ingressEndpoints) {
        registered = false;
        nextRegisterNs = System.nanoTime();
    }

    @Override
    public void onMessage(final long clusterSessionId, final long timestamp, final DirectBuffer in, final int offset,
                          final int length, final Header header) {
        headerDecoder.wrap(in, offset);
        if (headerDecoder.schemaId() != StartCheckStateDecoder.SCHEMA_ID) {
            return;
        }
        switch (headerDecoder.templateId()) {
            case AdminAckDecoder.TEMPLATE_ID -> {
                ackDecoder.wrapAndApplyHeader(in, offset, headerDecoder);
                if (ackDecoder.refTemplateId() == RegisterSessionEncoder.TEMPLATE_ID) {
                    onRegistered(ackDecoder.result(), ackDecoder.reason());
                }
            }
            case StartCheckStateDecoder.TEMPLATE_ID -> {
                stateDecoder.wrapAndApplyHeader(in, offset, headerDecoder);
                onStartCheckState();
            }
            default -> { } // the gate's announcements
        }
    }

    private void onRegistered(final AdminResult result, final int reason) {
        if (result == AdminResult.REJECTED) {
            refused = "the core refused the registration, reason " + reason;
            return;
        }
        registered = true;
        if (!state.coreConnected) {
            state.coreConnected = true;
            lastProblem = "";
            System.out.println("[PROJECTOR] core session open");
        }
    }

    private void onStartCheckState() {
        final StartCheckStateDecoder.ChecksDecoder checks = stateDecoder.checks();
        final int n = checks.count();
        final Checks now = n == 0 || n > MAX_CHECKS ? Checks.NONE : new Checks(new long[n], new long[n]);
        for (int i = 0; i < now.terms.length; i++) {
            checks.next();
            now.terms[i] = checks.term();
            now.timesUs[i] = checks.checkTimeUs();
        }
        if (!now.same(open)) {
            if (now.isEmpty()) {
                System.out.println("[PROJECTOR] start check over after " + reports + " report(s)");
            }
            reports = 0;
            nextReportNs = System.nanoTime();
        }
        open = now;
        state.startChecksOpen = now.terms.length;
    }
}
