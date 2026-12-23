// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.core.domain.Asset;
import com.openexchange.core.domain.Market;
import com.openexchange.core.infrastructure.generated.CoreConfigEncoder;
import com.openexchange.core.infrastructure.generated.DepositEncoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.WithdrawEncoder;
import org.agrona.concurrent.UnsafeBuffer;

import java.nio.ByteOrder;
import java.util.Arrays;

/**
 * Ingress frames for the wire ceiling tests, stamped with any header version. The body is this jar's encoding of a
 * template that has not grown since money schema 10 (Deposit, Withdraw, CoreConfig), so a frame "at v15" is exactly what
 * a later producer's frame looks like to this jar, and a frame "at v12" is what an earlier producer's frame looks like;
 * a jar that takes the header's version decodes it at that version.
 */
public final class WireVersionFrames {

    private static final int HEADER = MessageHeaderEncoder.ENCODED_LENGTH;
    public static final long GENESIS = 0x5EEDL;

    private final UnsafeBuffer buf = new UnsafeBuffer(new byte[4096]);
    private final MessageHeaderEncoder header = new MessageHeaderEncoder();

    private byte[] stamp(final int bodyLength, final int version) {
        buf.putShort(6, (short) version, ByteOrder.LITTLE_ENDIAN);
        return Arrays.copyOf(buf.byteArray(), HEADER + bodyLength);
    }

    public byte[] deposit(final int version, final long corr, final long user, final int asset, final long amount) {
        buf.setMemory(0, buf.capacity(), (byte) 0);
        final int len = new DepositEncoder().wrapAndApplyHeader(buf, 0, header).correlationId(corr).userId(user)
                .assetId(asset).amount(amount).requestIdHigh(0).requestIdLow(corr).encodedLength();
        return stamp(len, version);
    }

    public byte[] withdraw(final int version, final long corr, final long user, final int asset, final long amount) {
        buf.setMemory(0, buf.capacity(), (byte) 0);
        final int len = new WithdrawEncoder().wrapAndApplyHeader(buf, 0, header).correlationId(corr).userId(user)
                .assetId(asset).amount(amount).requestIdHigh(0).requestIdLow(corr).encodedLength();
        return stamp(len, version);
    }

    /** The compiled tables as a CoreConfig carrying {@code ceiling}, under a {@code version} header. */
    public byte[] coreConfig(final int version, final long corr, final long configVersion, final long behavior,
                             final int ceiling) {
        buf.setMemory(0, buf.capacity(), (byte) 0);
        final CoreConfigEncoder e = new CoreConfigEncoder().wrapAndApplyHeader(buf, 0, header).correlationId(corr)
                .configVersion(configVersion).behaviorVersion(behavior).genesisId(GENESIS).maxWireVersion(ceiling);
        final CoreConfigEncoder.MarketsEncoder m = e.marketsCount(Market.ALL.length);
        for (final Market d : Market.ALL) {
            m.next().marketId(d.marketId()).symbol(d.symbol()).baseAssetId(d.baseAsset().id())
                    .quoteAssetId(d.quoteAsset().id()).tickSize(500_000L).minPrice(500_000L)
                    .maxPrice(1_000_000_000_000_000L).lotSize(1);
        }
        final CoreConfigEncoder.AssetsEncoder a = e.assetsCount(Asset.values().length);
        for (final Asset d : Asset.values()) {
            a.next().assetId(d.id()).code(d.name()).scale((short) 8);
        }
        return stamp(e.encodedLength(), version);
    }
}
