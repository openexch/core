// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * Minimal Prometheus {@code /metrics} + JSON {@code /health} endpoint for the money projector.
 * The local agent reads {@link ProjectorState}'s volatile fields through a bounded HTTP worker pool.
 * {@code /health} flips to 503 the instant the projector halts on a detected gap. Each route answers only {@code GET} of
 * exactly its path with no query and no body: another method is 405, another path 404, a query or a body 400.
 */
public final class ProjectorMetricsServer {

    private static final int WORKERS = 2;
    private static final int QUEUE_CAPACITY = 16;

    private final ProjectorState state;
    private ThreadPoolExecutor workers;
    private HttpServer server;

    public ProjectorMetricsServer(final ProjectorState state) {
        this.state = state;
    }

    /** Starts the server. Port 0 binds an OS-assigned ephemeral port; read it back via {@link #port()}. */
    public void start(final int port) throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 0);
        // Exactly the path, GET, no query, no body (the kit's ExactGet, the members' and the replica's gate too).
        com.openexchange.cluster.ExactGet.route(server, "/metrics", this::handleMetrics);
        com.openexchange.cluster.ExactGet.route(server, "/health", this::handleHealth);
        workers = newWorkers();
        server.setExecutor(workers);
        server.start();
        System.out.println("[PROJECTOR] metrics /metrics + /health on port " + port());
    }

    static ThreadPoolExecutor newWorkers() {
        // Reject excess work instead of running it on the HTTP dispatcher.
        return new ThreadPoolExecutor(WORKERS, WORKERS, 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(QUEUE_CAPACITY),
                Thread.ofPlatform().daemon().name("projector-metrics-http-", 0).factory(),
                new ThreadPoolExecutor.AbortPolicy());
    }

    InetSocketAddress address() {
        return server.getAddress();
    }

    /** The actual bound port, resolving a requested port 0 to the ephemeral port the OS picked. */
    public int port() {
        return address().getPort();
    }

    public void stop() {
        if (server != null) {
            try {
                server.stop(0);
            } finally {
                if (workers != null) {
                    workers.shutdownNow();
                }
            }
        }
    }

    private void handleMetrics(final HttpExchange exchange) throws IOException {
        final byte[] body = render().getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "text/plain; version=0.0.4; charset=utf-8");
        exchange.sendResponseHeaders(200, body.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(body);
        }
    }

    private void handleHealth(final HttpExchange exchange) throws IOException {
        // Single-writer volatile fields: read each once so the pair reported is self-consistent.
        final boolean halted = state.halted;
        final boolean pgConnected = state.connectedToPg;
        final byte[] body = ("{\"halted\":" + halted + ",\"pgConnected\":" + pgConnected + "}")
                .getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.sendResponseHeaders(halted ? 503 : 200, body.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(body);
        }
    }

    String render() {
        final StringBuilder sb = new StringBuilder(1024);
        // Read before lastJournalSeq: an epoch withdraws this one first, so a pair never mixes an old last with a new
        // high-water.
        final long epochHighWater = state.epochHighWater;
        // Read before lastLogPosition, which is raised first: the position is never below the record's own.
        final long lastJournalSeq = state.lastJournalSeq;
        final long lastLogPosition = state.lastLogPosition;
        final long commitsDurably = state.commitsDurably;
        gauge(sb, "projector_halted",
                "1 if the projector is parked (a gap on every source, a payload conflict, a refused record), else 0",
                state.halted ? 1 : 0);
        gauge(sb, "projector_pg_connected", "1 if the projector's last Postgres flush/connect succeeded, else 0",
                state.connectedToPg ? 1 : 0);
        counter(sb, "projector_epochs_total", "Projector epochs started since process start", state.epochs);
        counter(sb, "projector_errors_total", "Epoch failures since process start", state.errors);
        counter(sb, "projector_rows_projected_total",
                "Journal records durably committed to Postgres", state.rowsProjected);
        counter(sb, "projector_duplicate_records_total",
                "Journal records at or below the high-water: not inserted, each compared with its stored rows",
                state.duplicateRecords);
        counter(sb, "projector_payload_conflicts_total",
                "Journal records that differ from their stored rows (each one parks the projector) - MUST stay 0",
                state.payloadConflicts);
        counter(sb, "projector_pruned_records_total",
                "Duplicates with no stored row because age-based retention deleted it (at or below its mark): accepted",
                state.prunedRecords);
        counter(sb, "projector_source_switches_total",
                "Gaps on one source answered by reading the next source before parking",
                state.sourceSwitches);
        counter(sb, "projector_version_refusals_total",
                "Records of a money journal schema, template, version or layout this projector does not read"
                        + " - MUST stay 0",
                state.versionRefusals);
        counter(sb, "projector_gaps_detected_total",
                "Dense journalSeq gaps detected (a lost money movement) - MUST stay 0; alert on any increase",
                state.gapsDetected);
        gauge(sb, "projector_gap_pending",
                "1 while a gap one source showed is neither filled by another source nor parked on, else 0; "
                        + "it parks after PROJECTOR_GAP_UNFILLED_PARK_MS",
                state.gapPending ? 1 : 0);
        gauge(sb, "projector_gap_high_water",
                "Postgres high-water right below the pending gap (meaningful while projector_gap_pending is 1)",
                state.gapPendingHighWater);
        gauge(sb, "projector_journal_behind_records",
                "Records of the money journal the database holds above the newest one in any reachable member's journal, "
                        + "after this lasted PROJECTOR_GAP_UNFILLED_PARK_MS; else 0. The members lost the end of their "
                        + "log: new movements can get numbers the database already holds",
                state.journalBehindRecords);
        counter(sb, "projector_source_stalls_total",
                "Journal-source stalls/losses detected and recovered by epoch restart - investigate if climbing",
                state.sourceStalls);
        counter(sb, "projector_pg_flush_failures_total",
                "Postgres flush failures (batch rolled back and retried, never skipped) - investigate if climbing",
                state.pgFlushFailures);
        gauge(sb, "projector_source_backlog_bytes",
                "Bytes recorded in the followed journal recording not yet delivered to the projector; "
                        + "sustained >0 while rows_projected is flat = the projector is behind",
                state.sourceBacklogBytes);
        gauge(sb, "projector_core_session_connected",
                "1 while the projector's own core session is open and registered, else 0: without it a start check waits"
                        + " for the money part",
                state.coreConnected ? 1 : 0);
        gauge(sb, "projector_start_checks_open", "Start checks the core announced as open", state.startChecksOpen);
        counter(sb, "projector_start_check_reports_total", "Answers sent to the core's open start checks",
                state.startCheckReports);
        counter(sb, "projector_start_check_unanswered_total",
                "Answers not given because the money database could not be read or cannot tell: the exchange stays closed",
                state.startCheckReadFailures);
        gauge(sb, "projector_journal_genesis_id", "Core genesis bound to this cursor", state.genesisId);
        gauge(sb, "projector_last_journal_seq",
                "journalSeq of the last record durably committed to Postgres", lastJournalSeq);
        if (lastLogPosition != ProjectorState.UNKNOWN) {
            gauge(sb, "projector_last_log_position",
                    "Core log position of the newest stored movement; absent while none is stored", lastLogPosition);
        }
        gauge(sb, "projector_history_first_seq",
                "The first movement this history has: 1, or the start an operator recorded after the database was lost "
                        + "(age-based retention does not change it)", state.historyFirstSeq);
        gauge(sb, "projector_history_first_time_us",
                "Cluster time from which this history is complete; 0 while it begins at the first movement",
                state.historyFirstTimeUs);
        if (commitsDurably != ProjectorState.UNKNOWN) {
            gauge(sb, "projector_pg_commits_durable",
                    "1 when a commit of the writer's own session survives a power loss (fsync and full_page_writes on, "
                            + "synchronous_commit not off), else 0; absent until it was read", commitsDurably);
        }
        if (epochHighWater != ProjectorState.NOT_COMPARED) {
            gauge(sb, "projector_epoch_high_water",
                    "Postgres high-water (MAX(journal_seq)) as of the start of the current epoch; absent until the "
                            + "stored rows up to it were compared with the journal", epochHighWater);
        }
        return sb.toString();
    }

    private static void gauge(final StringBuilder sb, final String name, final String help, final long value) {
        series(sb, name, "gauge", help, value);
    }

    private static void counter(final StringBuilder sb, final String name, final String help, final long value) {
        series(sb, name, "counter", help, value);
    }

    private static void series(final StringBuilder sb, final String name, final String type, final String help,
                               final long value) {
        sb.append("# HELP ").append(name).append(' ').append(help).append('\n');
        sb.append("# TYPE ").append(name).append(' ').append(type).append('\n');
        sb.append(name).append(' ').append(value).append('\n');
    }
}
