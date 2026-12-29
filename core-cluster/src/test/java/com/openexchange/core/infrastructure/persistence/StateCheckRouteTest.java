// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.member.SnapshotModeSettings;
import com.openexchange.cluster.member.StateCheck;
import com.openexchange.cluster.member.StateCheckRequest;
import com.openexchange.core.TestPorts;
import io.aeron.cluster.service.Cluster;
import io.aeron.cluster.service.ClusteredServiceContainer;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** {@code GET /state-check} of a member that takes no snapshot here: there, strict, and never without an answer. */
public class StateCheckRouteTest {

    private static final long GENESIS = 0x5EEDL;

    @Rule
    public final TemporaryFolder tmp = new TemporaryFolder();
    private final HttpClient http = HttpClient.newHttpClient();
    private final int port = TestPorts.port();

    @Test
    public void theRouteIsIdleWithoutARequestAndTakesNothingButAPlainGet() throws Exception {
        final CoreClusteredService service = started(SnapshotModeSettings.defaults());
        try {
            final HttpResponse<String> idle = send("GET", "");
            assertEquals(200, idle.statusCode());
            assertTrue(idle.body(), idle.body().startsWith("{\"id\":null,\"state\":\"idle\",\"position\":null,"));
            assertEquals("a query", 400, send("GET", "?id=1").statusCode());
            assertEquals("another method", 405, send("POST", "").statusCode());
            assertEquals("a longer path", 404, send("GET", "/x").statusCode());
        } finally {
            stop(service);
        }
    }

    /** SNAPSHOT_MODE=off: a request is answered, and the answer is that the digest is not known. */
    @Test
    public void onFullSnapshotsTheDigestIsNotKnown() throws Exception {
        final CoreClusteredService service = started(SnapshotModeSettings.defaults());
        try {
            ApplierParityRig.inject(service, "publishedGenesisId", GENESIS);
            final Path file = StateCheckRequest.file(tmp.getRoot());
            Files.createDirectories(file.getParent());
            Files.write(file, new StateCheckRequest("off", GENESIS, System.currentTimeMillis() + 60_000, 1_000, false)
                    .encode());
            final MemberProducer producer = new MemberProducer(service);
            final long deadline = System.nanoTime() + 20_000_000_000L;
            String body;
            do {
                assertTrue("an answer in time", System.nanoTime() - deadline < 0);
                producer.backgroundWork();
                Thread.sleep(20);
                body = send("GET", "").body();
            } while (!body.contains("\"id\":\"off\""));
            assertTrue(body, body.contains("\"state\":\"not_known\"") && body.contains("\"digest\":null")
                    && body.endsWith("\"reason\":\"not_shadow_mode\"}"));
        } finally {
            stop(service);
        }
    }

    /** The service's producer, driven as its duty cycle does. */
    private record MemberProducer(CoreClusteredService service) {
        void backgroundWork() {
            ((com.openexchange.cluster.member.MemberShadowProducer) ApplierParityRig.read(service,
                    CoreClusteredService.class, "shadowProducer")).onBackgroundWork(System.nanoTime(), 0L, 0);
        }
    }

    private CoreClusteredService started(final SnapshotModeSettings settings) throws Exception {
        final File clusterDir = tmp.getRoot();
        final CoreClusteredService service = new CoreClusteredService(settings);
        service.nodeEndpointPort(port);
        ApplierParityRig.inject(service, "cluster", Proxy.newProxyInstance(Cluster.class.getClassLoader(),
                new Class<?>[] {Cluster.class}, (proxy, method, args) -> {
                    if (method.getName().equals("context")) {
                        return new ClusteredServiceContainer.Context().clusterDir(clusterDir);
                    }
                    throw new UnsupportedOperationException(method.getName());
                }));
        final Method start = CoreClusteredService.class.getDeclaredMethod("startNodeEndpoint");
        start.setAccessible(true);
        start.invoke(service);
        return service;
    }

    private static void stop(final CoreClusteredService service) {
        ((com.openexchange.cluster.NodeEndpoint) ApplierParityRig.read(service, CoreClusteredService.class,
                "nodeEndpoint")).stop();
        ((StateCheck) ApplierParityRig.read(service, CoreClusteredService.class, "stateCheck")).close();
    }

    private HttpResponse<String> send(final String method, final String after) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + StateCheck.ROUTE + after))
                .method(method, HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());
    }
}
