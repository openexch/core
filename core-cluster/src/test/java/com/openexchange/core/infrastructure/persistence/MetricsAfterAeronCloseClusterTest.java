// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.core.cluster.TestAuth;
import com.openexchange.core.infrastructure.journal.OrderJournalRuntime;
import com.openexchange.core.infrastructure.journal.OrderJournalSettings;
import io.aeron.Aeron;
import io.aeron.Publication;
import io.aeron.cluster.ClusteredMediaDriver;
import io.aeron.cluster.service.Cluster;
import io.aeron.cluster.service.ClusteredServiceContainer;
import org.agrona.CloseHelper;
import org.agrona.IoUtil;
import org.agrona.concurrent.BackoffIdleStrategy;
import org.junit.Test;

import java.io.File;
import java.lang.reflect.Field;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * {@code /metrics} on a member whose Aeron client is already closed. When the client closes itself (the driver died, a
 * service interval was missed) Aeron ends the service without {@code onTerminate}, so nothing stops the probe endpoint,
 * and the client then unmaps the counters file. A metric that reads a counter through the client touches unmapped
 * memory: the JVM dies with SIGSEGV instead of the member's own exit status. With such a metric this test does not
 * fail an assertion, its JVM crashes.
 */
public class MetricsAfterAeronCloseClusterTest {

    private static final int PORT_BASE = 19700;
    private static final int NODE_PORT = PORT_BASE + com.openexchange.cluster.ClusterPorts.NODE_ENDPOINT_OFFSET;
    private static final int PROBE_STREAM = 7_301;

    private final HttpClient http = HttpClient.newHttpClient();

    @Test(timeout = 120_000)
    public void theEndpointAnswersAfterTheServicesAeronClientClosed() throws Exception {
        System.setProperty("core.node.port", Integer.toString(NODE_PORT));
        System.setProperty("snapshot.interval.minutes", "0");
        final File tmp = new File(System.getProperty("java.io.tmpdir"), "core-metrics-after-close-" + PORT_BASE);
        IoUtil.delete(tmp, true);
        final String aeronDir = new File(tmp, "driver").getAbsolutePath();
        final CoreClusteredService service = new CoreClusteredService();
        // the journal brings the settings that name the probed stream; a start waits for its writer's recording
        final OrderJournalSettings settings = OrderJournalSettings.with(Map.of(
                OrderJournalSettings.Key.CORE_ARCHIVE_REPLAY_PROBE_STREAM, Integer.toString(PROBE_STREAM)));
        final OrderJournalRuntime journal = OrderJournalRuntime.create(0, settings);
        service.setOrderJournal(journal.journal(), settings);
        ClusteredMediaDriver mediaDriver = null;
        ClusteredServiceContainer container = null;
        Aeron reader = null;
        Cluster cluster = null;
        try {
            final ClusterConfig cfg = ClusterConfig.create(TestAuth.memberEnv(), 0, List.of("localhost"), PORT_BASE,
                    new File(tmp, "node0"), service);
            cfg.memberCompat(cfg.memberCompat(), com.openexchange.cluster.MemberCompat.testRefusal("rig"));
            cfg.aeronDirectoryName(aeronDir);
            cfg.idleStrategySupplier(BackoffIdleStrategy::new);
            cfg.errorHandler(Throwable::printStackTrace);
            cfg.consensusModuleContext()
                    .ingressChannel("aeron:udp?term-length=64k")
                    .logChannel("aeron:udp?term-length=64k")
                    .leaderHeartbeatIntervalNs(TimeUnit.MILLISECONDS.toNanos(100))
                    .leaderHeartbeatTimeoutNs(TimeUnit.SECONDS.toNanos(1))
                    .electionTimeoutNs(TimeUnit.SECONDS.toNanos(1))
                    .startupCanvassTimeoutNs(TimeUnit.SECONDS.toNanos(2))
                    .terminationTimeoutNs(TimeUnit.SECONDS.toNanos(2));
            mediaDriver = ClusteredMediaDriver.launch(
                    cfg.mediaDriverContext().dirDeleteOnStart(true).dirDeleteOnShutdown(true),
                    cfg.archiveContext(), cfg.consensusModuleContext());
            System.setProperty("transport.idle.mode", "backoff");
            journal.start(cfg.aeronArchiveContext().clone(), Throwable::printStackTrace, Thread::new);
            System.clearProperty("transport.idle.mode");
            container = ClusteredServiceContainer.launch(cfg.clusteredServiceContext().terminationHook(() -> { }));

            // the member has updated its egress values and created their Aeron counters
            awaitValue("core_egress_pending_bytes", 0);
            awaitValue("core_egress_peak_pending_bytes", 0);
            awaitValue("core_egress_back_pressured_total", 0);
            awaitValue("core_archive_replays_active", 0);
            // a network publication on the probed stream is what a replay to that stream looks like to the driver
            reader = Aeron.connect(new Aeron.Context().aeronDirectoryName(aeronDir));
            final Publication replay = reader.addPublication("aeron:udp?endpoint=localhost:" + (PORT_BASE + 90),
                    PROBE_STREAM);
            awaitValue("core_archive_replays_active", 1);

            cluster = (Cluster) field(service, "cluster");
            cluster.aeron().close(); // returns with the counters file unmapped, as after a client's own termination
            assertTrue(cluster.aeron().isClosed());

            for (int i = 0; i < 20; i++) {
                final String body = metrics();
                assertEquals("0", ServiceProbe.seriesValue(body, "core_egress_pending_bytes"));
                assertEquals("0", ServiceProbe.seriesValue(body, "core_egress_peak_pending_bytes"));
                assertEquals("0", ServiceProbe.seriesValue(body, "core_egress_back_pressured_total"));
                assertEquals("read from the driver, not through the closed client", "1",
                        ServiceProbe.seriesValue(body, "core_archive_replays_active"));
            }
            replay.close();
        } finally {
            CloseHelper.quietClose(reader);
            CloseHelper.quietClose(container);
            if (cluster != null) {
                service.onTerminate(cluster); // Aeron did not call it: the endpoint and the member's threads still run
            }
            CloseHelper.quietClose(journal);
            CloseHelper.quietClose(mediaDriver);
            IoUtil.delete(tmp, true);
            System.clearProperty("core.node.port");
            System.clearProperty("snapshot.interval.minutes");
        }
    }

    private void awaitValue(final String series, final long expected) throws Exception {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        String seen = null;
        while (System.nanoTime() - deadline < 0) {
            try {
                seen = ServiceProbe.seriesValue(metrics(), series);
            } catch (final java.io.IOException notYet) {
                seen = notYet.toString();
            }
            if (Long.toString(expected).equals(seen)) {
                return;
            }
            Thread.sleep(50);
        }
        throw new AssertionError(series + " is " + seen + ", expected " + expected);
    }

    private String metrics() throws Exception {
        final HttpResponse<String> response = http.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + NODE_PORT + "/metrics")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, response.statusCode());
        return response.body();
    }

    private static Object field(final CoreClusteredService service, final String name) throws Exception {
        final Field f = CoreClusteredService.class.getDeclaredField(name);
        f.setAccessible(true);
        return f.get(service);
    }
}
