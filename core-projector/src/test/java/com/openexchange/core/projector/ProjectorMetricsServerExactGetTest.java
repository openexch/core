// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * The projector's {@code /metrics} and {@code /health} answer only a GET of exactly their path, with no query and no
 * body: a longer path is 404 (the JDK server matches contexts by prefix), another method 405, a query or a body 400.
 */
public class ProjectorMetricsServerExactGetTest {

    private final ProjectorMetricsServer server = new ProjectorMetricsServer(new ProjectorState());
    private final HttpClient client = HttpClient.newHttpClient();

    @Before
    public void start() throws Exception {
        server.start(0);
    }

    @After
    public void stop() {
        server.stop();
    }

    private HttpResponse<String> send(final String method, final String path, final String body) throws Exception {
        final HttpRequest.BodyPublisher publisher = body == null ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(body);
        return client.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + server.port() + path))
                .method(method, publisher).build(), HttpResponse.BodyHandlers.ofString());
    }

    @Test
    public void bindsOnlyToTheAgentLoopback() {
        assertEquals("127.0.0.1", server.address().getAddress().getHostAddress());
    }

    @Test
    public void rejectsOverflowWithoutStartingMoreWorkers() throws Exception {
        final ThreadPoolExecutor pool = ProjectorMetricsServer.newWorkers();
        final CountDownLatch running = new CountDownLatch(2);
        final CountDownLatch release = new CountDownLatch(1);
        try {
            for (int i = 0; i < 2; i++) {
                pool.execute(() -> {
                    running.countDown();
                    try {
                        release.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
            }
            assertTrue(running.await(5, TimeUnit.SECONDS));
            for (int i = 0; i < 16; i++) {
                pool.execute(() -> { });
            }
            assertThrows(RejectedExecutionException.class, () -> pool.execute(() -> { }));
            assertEquals(2, pool.getLargestPoolSize());
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
        assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
    }

    @Test
    public void theExactPathsAnswer() throws Exception {
        final HttpResponse<String> metrics = send("GET", "/metrics", null);
        assertEquals(200, metrics.statusCode());
        assertTrue(metrics.body(), metrics.body().contains("projector_halted 0"));
        final HttpResponse<String> health = send("GET", "/health", null);
        assertEquals(200, health.statusCode());
        assertEquals("{\"halted\":false,\"pgConnected\":false}", health.body());
    }

    @Test
    public void aLongerPathIsNotFound() throws Exception {
        for (final String path : new String[] {"/metricsx", "/metrics/", "/metrics/anything", "/healthz", "/health/x",
                "/"}) {
            assertEquals(path, 404, send("GET", path, null).statusCode());
        }
    }

    @Test
    public void anotherMethodIsRefused() throws Exception {
        for (final String method : new String[] {"POST", "PUT", "DELETE"}) {
            final HttpResponse<String> r = send(method, "/metrics", null);
            assertEquals(method, 405, r.statusCode());
            assertEquals(method, "GET", r.headers().firstValue("Allow").orElse(""));
        }
    }

    @Test
    public void aQueryOrABodyIsRefused() throws Exception {
        assertEquals(400, send("GET", "/metrics?format=json", null).statusCode());
        assertEquals(400, send("GET", "/health?x", null).statusCode());
        assertEquals(400, send("GET", "/health", "{}").statusCode());
    }
}
