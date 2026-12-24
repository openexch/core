// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.metrics;

import com.openexchange.core.application.engine.feed.V3Rig;
import org.junit.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.Assert.assertTrue;

/**
 * {@code grafana/alerts.yml} and {@code prometheus.yml}: the scrape job, the
 * {@code rule_files} reference, every alert of the contract table, and every expression naming a series the node
 * registers: the order engine's registrar or the service's own {@code /metrics} body.
 */
public class AlertsFileTest {

    private static final Path GRAFANA = Path.of("..", "grafana");

    @Test
    public void scrapeJobAndRuleFiles() throws Exception {
        final String prom = Files.readString(GRAFANA.resolve("prometheus.yml"));
        assertTrue("rule_files: [alerts.yml]", Pattern.compile("rule_files:\\s*\\n\\s*-\\s*alerts\\.yml").matcher(prom).find());
        assertTrue("the core-nodes job", prom.contains("job_name: core-nodes"));
        assertTrue("on /metrics", prom.contains("metrics_path: /metrics"));
        assertTrue("base 9300 + nodeId x stride 100 + 6", prom.contains("localhost:9306") && prom.contains("localhost:9406")
                && prom.contains("localhost:9506"));
    }

    @Test
    public void everyAlertOfTheTableAndEverySeriesRegistered() throws Exception {
        final String alerts = Files.readString(GRAFANA.resolve("alerts.yml"));
        for (final String name : new String[] {"FeedDuplicateMismatch", "FeedUnverifiedNoLaneBehind", "FeedUnverifiedLong", "FeedLatched",
                "StartCheckWaiting", "CoreBehind", "MatchClockAhead", "MatchClockBehind", "OrdersWronglyLate",
                "GlobalGateClosed", "MeLinkFault", "MeCapacityWhileOpen", "ReleaseBacklogParked", "OrderQuarantined", "DispatchStuck",
                "ReleasePathStuck",
                "MeCapacityParked", "CoreTickEpochDrops", "CoreTickInvalid", "CoreIngressUnknownTemplate"}) {
            assertTrue("alert " + name, alerts.contains("alert: " + name));
        }
        final java.util.Set<String> registered = new java.util.HashSet<>(
                OrderEngineMetricsTest.scrape(V3Rig.open().engine.metricsView()).keySet());
        registered.addAll(serviceSeries());
        registered.addAll(OrderEngineMetricsTest.typed(V3Rig.open().engine.metricsView()));
        final TreeSet<String> named = new TreeSet<>();
        final Matcher m = Pattern.compile("\\bcore_[a-z_]+").matcher(alerts.replaceAll("(?m)^\\s*#.*$", "")
                .replaceAll("summary: \".*\"", ""));
        while (m.find()) {
            named.add(m.group());
        }
        assertTrue("the expressions name series", named.size() > 15);
        for (final String s : named) {
            assertTrue("alerts.yml names " + s + ", which the node does not register", registered.contains(s));
        }
    }

    /** The series names of the service's own {@code /metrics} body (unlabelled lines). */
    private static java.util.Set<String> serviceSeries() {
        final java.util.Set<String> out = new java.util.HashSet<>();
        final String body = com.openexchange.core.infrastructure.persistence.ServiceProbe.metrics(
                new com.openexchange.core.infrastructure.persistence.CoreClusteredService());
        for (final String line : body.split("\n")) {
            if (line.startsWith("core_")) {
                final int end = line.indexOf(line.contains("{") ? '{' : ' ');
                out.add(line.substring(0, end));
            }
        }
        return out;
    }

    /** A quarantined order keeps its hold locked until an operator acts: it pages, and only after five minutes. */
    @Test
    public void aQuarantinedOrderPages() throws Exception {
        final String alerts = Files.readString(GRAFANA.resolve("alerts.yml"));
        final int at = alerts.indexOf("alert: OrderQuarantined");
        final String block = alerts.substring(at, alerts.indexOf("- alert:", at));
        assertTrue(block, block.contains("expr: max(core_order_quarantined) > 0\n        for: 5m\n        labels: {severity: page}"));
    }

    /** A sender still on a removed template is a silent drop: the unknown-template counter is what alerts on it. */
    @Test
    public void anUnknownTemplateWarns() throws Exception {
        final String alerts = Files.readString(GRAFANA.resolve("alerts.yml")).replaceAll("(?m)^\\s*#.*$", "");
        final int at = alerts.indexOf("alert: CoreIngressUnknownTemplate");
        assertTrue("alert CoreIngressUnknownTemplate present", at >= 0);
        final int next = alerts.indexOf("- alert:", at + 5);
        final String block = alerts.substring(at, next < 0 ? alerts.length() : next);
        assertTrue(block, block.contains("expr: increase(core_ingress_unknown_template_total[5m]) > 0"));
        assertTrue(block, block.contains("severity: warning"));
        assertTrue("core_ingress_unknown_template_total is registered", serviceSeries().contains(
                "core_ingress_unknown_template_total"));
    }

    @Test
    public void tickAlertsPageAndUnboundIsNotAlerted() throws Exception {
        // Epoch drops and invalid ticks page; unbound drops are expected at genesis and never alerted
        final String alerts = Files.readString(GRAFANA.resolve("alerts.yml")).replaceAll("(?m)^\\s*#.*$", "");
        final Map<String, String> exprs = Map.of("CoreTickEpochDrops", "expr: increase(core_ticks_epoch_drop_total[5m]) > 0",
                "CoreTickInvalid", "expr: increase(core_ticks_invalid_total[5m]) > 0");
        for (final Map.Entry<String, String> e : exprs.entrySet()) {
            final String name = e.getKey();
            final int at = alerts.indexOf("alert: " + name);
            assertTrue("alert " + name + " present", at >= 0);
            final int next = alerts.indexOf("- alert:", at + 5);
            final String block = alerts.substring(at, next < 0 ? alerts.length() : next);
            assertTrue(name + " pages", block.contains("severity: page"));
            assertTrue(name + " reads exactly: " + e.getValue(), block.contains(e.getValue()));
        }
        assertTrue("core_ticks_unbound_total is exported", OrderEngineMetricsTest.scrape(V3Rig.open().engine.metricsView())
                .containsKey("core_ticks_unbound_total"));
        assertTrue("and not named by any alert", !alerts.contains("core_ticks_unbound_total"));
    }

    @Test
    public void dispatchStuckRow() throws Exception {
        // Verbatim
        final String alerts = Files.readString(GRAFANA.resolve("alerts.yml"));
        assertTrue(alerts.contains("expr: changes(core_pending_oldest_seq[2m]) == 0 and core_pending_commands > 0 and "
                + "core_me_capacity_parked == 0"));
        final int at = alerts.indexOf("alert: DispatchStuck");
        assertTrue("severity page", alerts.indexOf("severity: page", at) < alerts.indexOf("- alert:", at + 5));
    }
}
