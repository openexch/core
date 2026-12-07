// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.feedharness;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * The identity of the production code a harness build runs: a content id, never a commit. {@code id} is the sha256 of
 * the sorted lines {@code <path> <git blob id>} of every file under {@code <module>/src/main/} (tracked and untracked,
 * the working tree as it is). It is a function of paths and file contents only, so anyone can recompute it from any
 * commit with {@link #atRef} (the same function over {@code git ls-tree -r <commit>}), a squash merge keeps it, and no
 * branch or tag has to stay alive for it to mean something. The harness jar carries it as {@code main_tree_id};
 * cluster-tools pins it next to the jar's sha256.
 */
public final class MainTree {

    private MainTree() {
    }

    static boolean isMain(final String path) {
        final int i = path.indexOf("/src/main/");
        return i > 0 && path.indexOf('/') == i;
    }

    /** path -> blob id of the working tree's main files. */
    public static Map<String, String> workingTree(final Path root) throws IOException {
        final List<String> files = new ArrayList<>();
        for (final String f : git(root, null, "ls-files", "-co", "--exclude-standard").split("\n")) {
            if (!f.isEmpty() && isMain(f) && root.resolve(f).toFile().isFile()) {
                files.add(f);
            }
        }
        final String ids = git(root, String.join("\n", files) + "\n", "hash-object", "--stdin-paths");
        final String[] lines = ids.split("\n");
        if (lines.length != files.size()) {
            throw new IOException("hash-object returned " + lines.length + " ids for " + files.size() + " files");
        }
        final Map<String, String> out = new TreeMap<>();
        for (int i = 0; i < files.size(); i++) {
            out.put(files.get(i), lines[i]);
        }
        return out;
    }

    /** path -> blob id of the main files at {@code ref}. */
    public static Map<String, String> atRef(final Path root, final String ref) throws IOException {
        final Map<String, String> out = new TreeMap<>();
        for (final String line : git(root, null, "ls-tree", "-r", ref).split("\n")) {
            if (line.isEmpty()) {
                continue;
            }
            final int tab = line.indexOf('\t');
            final String path = line.substring(tab + 1);
            final String[] meta = line.substring(0, tab).split(" ");
            if (isMain(path) && meta[1].equals("blob")) {
                out.put(path, meta[2]);
            }
        }
        return out;
    }

    public static String id(final Map<String, String> tree) {
        final StringBuilder sb = new StringBuilder();
        for (final Map.Entry<String, String> e : tree.entrySet()) {
            sb.append(e.getKey()).append(' ').append(e.getValue()).append('\n');
        }
        return FeedFiles.sha256Hex(sb.toString().getBytes(StandardCharsets.UTF_8));
    }

    public static String git(final Path root, final String stdin, final String... args) throws IOException {
        final List<String> cmd = new ArrayList<>();
        cmd.add("git");
        cmd.add("-C");
        cmd.add(root.toString());
        cmd.addAll(List.of(args));
        final Process p = new ProcessBuilder(cmd).redirectErrorStream(false).start();
        if (stdin != null) {
            try (OutputStream o = p.getOutputStream()) {
                o.write(stdin.getBytes(StandardCharsets.UTF_8));
            }
        } else {
            p.getOutputStream().close();
        }
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (InputStream s = p.getInputStream()) {
            s.transferTo(out);
        }
        final byte[] errBytes = p.getErrorStream().readAllBytes();
        try {
            if (p.waitFor() != 0) {
                throw new IOException("git " + String.join(" ", args) + " failed: " + new String(errBytes, StandardCharsets.UTF_8));
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException(e);
        }
        return out.toString(StandardCharsets.UTF_8);
    }
}
