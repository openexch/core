// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.shadow.LogicalShadow;
import com.openexchange.cluster.shadow.ShadowCatalog;
import com.openexchange.cluster.shadow.ShadowEntry;
import com.openexchange.cluster.shadow.ShadowKind;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * The state images of one log position that this member could compare, for the metrics page. In shadow mode a member's
 * own snapshot is a stub without state, so its {@code core_snapshot_state_hash} is absent; what can agree or differ are
 * the images different producers wrote at one position, as this member's archive holds them:
 *
 * <pre>
 * core_snapshot_images_position 193216736
 * core_snapshot_images_conflict 0
 * core_snapshot_image_digest{producer="F1",copy="0"} 1234567890123456789
 * core_snapshot_image_digest{producer="R0",copy="0"} 1234567890123456789
 * </pre>
 *
 * <p>The conflict flag is the catalog's own verdict: copies of one position with equal digests still conflict when
 * their term, cluster time or journal position differ.</p>
 *
 * <p>The position is the newest of two: the one this member attests (two producers, every copy read in full here, the
 * floor's own witness rule), and the newest one whose copies disagree. A position with one producer is neither, so a
 * stub or a single image never shows as an agreement. The digest is the image's payload digest as an unsigned decimal:
 * compare the text, a float loses digits. Telemetry only; reads one immutable scan, on the scraper's thread.</p>
 */
final class ShadowImageMetrics {

    private ShadowImageMetrics() {
    }

    /**
     * @param scan     the housekeeping's latest scan, or null before the first
     * @param attested the position this member attests, -1 for none
     */
    static String render(final ShadowCatalog.Scan scan, final long attested) {
        LogicalShadow newest = null;
        List<ShadowEntry> images = List.of();
        if (scan != null) {
            for (final LogicalShadow v : scan.verified()) {
                if (attested >= 0 && v.logPosition() == attested) {
                    final List<ShadowEntry> aligned = verifiedAligned(v);
                    if (producers(aligned) >= 2) { // under any-verified one producer is attested too
                        newest = v;
                        images = aligned;
                    }
                }
            }
            for (final LogicalShadow c : scan.conflicts()) {
                if (newest == null || c.logPosition() > newest.logPosition()) {
                    newest = c;
                    images = c.copies();
                }
            }
        }
        final StringBuilder sb = new StringBuilder(512);
        sb.append("# HELP core_snapshot_images_position Newest log position at which this member compared the state"
                + " images of two producers (-1 = none)\n");
        sb.append("# TYPE core_snapshot_images_position gauge\n");
        sb.append("core_snapshot_images_position ").append(newest == null ? -1 : newest.logPosition()).append('\n');
        if (newest == null) {
            return sb.toString();
        }
        sb.append("# HELP core_snapshot_images_conflict 1 when the images at core_snapshot_images_position disagree in"
                + " content, term, cluster time or journal position\n");
        sb.append("# TYPE core_snapshot_images_conflict gauge\n");
        sb.append("core_snapshot_images_conflict ").append(newest.conflict() ? 1 : 0).append('\n');
        sb.append("# HELP core_snapshot_image_digest Payload digest of each image at core_snapshot_images_position,"
                + " unsigned decimal, by producer (F<member id>, R<replica slot>); equal digests are equal state\n");
        sb.append("# TYPE core_snapshot_image_digest gauge\n");
        final Map<String, Integer> copies = new TreeMap<>();
        for (final ShadowEntry e : images) {
            if (e.header() == null) {
                continue;
            }
            sb.append("core_snapshot_image_digest{producer=\"").append(e.producer()).append("\",copy=\"")
                    .append(copies.merge(e.producer(), 1, Integer::sum) - 1).append("\"} ")
                    .append(Long.toUnsignedString(e.header().payloadDigest())).append('\n');
        }
        return sb.toString();
    }

    private static List<ShadowEntry> verifiedAligned(final LogicalShadow v) {
        final List<ShadowEntry> out = new ArrayList<>();
        for (final ShadowEntry e : v.copies()) {
            if (e.state() == ShadowEntry.State.VERIFIED && e.header() != null
                    && e.header().kind() == ShadowKind.ALIGNED.code()) {
                out.add(e);
            }
        }
        return out;
    }

    private static int producers(final List<ShadowEntry> images) {
        final Set<String> out = new HashSet<>();
        for (final ShadowEntry e : images) {
            out.add(e.producer());
        }
        return out.size();
    }
}
