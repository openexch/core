// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core;

import com.openexchange.cluster.UnknownSettings;
import org.junit.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * The accepted list of {@code core-cluster.jar} is what the jar reads under {@code CORE_} and {@code core.}: every such
 * name in the module sources (core-cluster and core-common, main) is accepted, a retired name, or a named non-setting.
 * A new setting that is not added to {@link CoreSettingNames} fails here, before a deploy that sets it fails at boot.
 */
public class CoreSettingNamesTest {

    private static final Pattern ENV_NAME = Pattern.compile("\\bCORE_[A-Z0-9_]*[A-Z0-9]\\b");
    private static final Pattern PROPERTY_NAME = Pattern.compile("\"(core\\.[a-z0-9.]*[a-z0-9])\"");

    /** Names in the sources that are not settings of this jar, each with its reason. */
    private static final Map<String, String> NOT_SETTINGS = Map.of(
            "CORE_ASSET_BYTES", "a snapshot codec size constant",
            "CORE_MARKET_BYTES", "a snapshot codec size constant",
            "CORE_CONFIG", "a word in a snapshot refusal text",
            "CORE_CONFIG_FAILED", "a replica stop reason constant",
            "CORE_DETECTED_IDENTITY", "the feed lane identity of a gap the core detected",
            "CORE_GAP_SUPPRESSED", "a FeedSeams constant",
            "CORE_BEHIND", "a reject, gate and halt reason",
            "CORE_JAR", "the launcher's jar path, unset before the JVM starts");

    private static Set<String> retired() {
        final Set<String> names = new TreeSet<>();
        for (final com.openexchange.core.config.RetiredSettings.Rename r
                : com.openexchange.core.config.RetiredSettings.TABLE) {
            names.add(r.retired());
        }
        return names;
    }

    private static Map<String, String> namesInSources() throws IOException {
        final Map<String, String> found = new TreeMap<>();
        for (final Path root : List.of(Path.of("src", "main", "java"),
                Path.of("..", "core-common", "src", "main", "java"))) {
            try (Stream<Path> files = Files.walk(root)) {
                for (final Path f : (Iterable<Path>)files.filter(p -> p.toString().endsWith(".java"))::iterator) {
                    if (f.toString().contains("/generated/")) {
                        continue;
                    }
                    final String text = Files.readString(f);
                    for (final Pattern p : List.of(ENV_NAME, PROPERTY_NAME)) {
                        final Matcher m = p.matcher(text);
                        while (m.find()) {
                            found.putIfAbsent(m.groupCount() > 0 ? m.group(1) : m.group(), f.getFileName().toString());
                        }
                    }
                }
            }
        }
        return found;
    }

    @Test
    public void everyNameUnderThePrefixesInTheSourcesIsAcceptedRetiredOrANamedNonSetting() throws IOException {
        final Set<String> accepted = CoreSettingNames.accepted();
        final Set<String> retired = retired();
        final Map<String, String> unexplained = new TreeMap<>();
        for (final Map.Entry<String, String> e : namesInSources().entrySet()) {
            final String name = e.getKey();
            if (!accepted.contains(name) && !retired.contains(name) && !NOT_SETTINGS.containsKey(name)) {
                unexplained.put(name, e.getValue());
            }
        }
        assertEquals("a name under CORE_/core. that core-cluster.jar would refuse at boot: add it to CoreSettingNames"
                + " if the jar reads it, else to NOT_SETTINGS with the reason", Map.of(), unexplained);
    }

    @Test
    public void everyAcceptedNameIsUnderThePrefixesAndInTheSources() throws IOException {
        final Map<String, String> inSources = namesInSources();
        for (final String name : CoreSettingNames.accepted()) {
            assertTrue(name, name.startsWith("CORE_") || name.startsWith("core."));
            assertTrue("accepted but named nowhere in the sources: " + name, inSources.containsKey(name));
        }
    }

    @Test
    public void theNamesTheDeployFilesSetAreAccepted() {
        assertNull(UnknownSettings.refusal("core-cluster.jar", CoreSettingNames.ENV_PREFIXES,
                CoreSettingNames.PROPERTY_PREFIXES, CoreSettingNames.accepted(),
                List.of("CORE_ROLE", "CORE_NODE_PORT", "CORE_AUTH_KEYS", "CORE_AUTH_CREDENTIAL",
                        "CORE_DRIVER_DIR_ACTIVE_MS", "CORE_ORDER_JOURNAL_TERM_LENGTH", "CORE_ELECTION_TIMEOUT_MS",
                        "CORE_ARCHIVE_REPLAY_PROBE_STREAM", "CLUSTER_NODE", "BASE_DIR"),
                List.of("core.role", "core.node.port", "core.egress.max.capacity.bytes", "aeron.dir")));
    }

    @Test
    public void aMisspeltNameAndAnotherProcesssSettingAreRefused() {
        final String line = UnknownSettings.refusal("core-cluster.jar", CoreSettingNames.ENV_PREFIXES,
                CoreSettingNames.PROPERTY_PREFIXES, CoreSettingNames.accepted(),
                List.of("CORE_NODE_PROT", "CORE_TOOL_AUTH_CREDENTIAL", "CORE_JAR"), List.of("core.rol"));
        assertTrue(line, line.contains("the environment variables CORE_JAR, CORE_NODE_PROT, CORE_TOOL_AUTH_CREDENTIAL"
                + " and the system property core.rol are not a setting of this process"));
    }
}
