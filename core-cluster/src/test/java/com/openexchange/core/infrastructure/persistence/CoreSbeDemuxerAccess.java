// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

/** Test access to the demuxer's package-private template table from other test packages. */
public final class CoreSbeDemuxerAccess {

    private CoreSbeDemuxerAccess() {
    }

    /** The minimum root block length of a known template, -1 for a template this build does not define. */
    public static int blockLength(final int templateId) {
        return CoreSbeDemuxer.blockLength(templateId);
    }

    /** The minimum root block length of a known template under a {@code version} header, -1 when not an ingress one. */
    public static int blockLength(final int templateId, final int version) {
        return CoreSbeDemuxer.blockLength(templateId, version);
    }

    /** The floor of the jar range. */
    public static int minSupportedVersion() {
        return CoreSbeDemuxer.MIN_SUPPORTED_SCHEMA_VERSION;
    }

    /** A demuxer standing in for a jar whose highest supported money-schema version is {@code maxSupportedVersion}. */
    public static CoreSbeDemuxer demuxer(final com.openexchange.core.application.engine.CoreEngine engine,
                                         final int maxSupportedVersion) {
        return new CoreSbeDemuxer(engine, maxSupportedVersion);
    }

    /**
     * Stand a member in for a build whose highest supported money-schema version is {@code version}, this build's or
     * one above it: its demuxer's range and its behaviour table both move, as they would with a different build. Its
     * frames of the version above are written with this build's codecs, the only ones there are.
     */
    public static void standInForJar(final CoreClusteredService service, final int version) {
        service.demuxer().setMaxSupportedVersionForTest(version);
        service.useEgressVersions(v -> Math.min(v, com.openexchange.core.infrastructure.generated.MessageHeaderEncoder.SCHEMA_VERSION));
        com.openexchange.core.application.engine.config.TestBuilds.install(service.engine(),
                com.openexchange.core.application.engine.config.TestBuilds.ofWire(version));
    }
}
