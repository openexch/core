// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.domain.commands;

/**
 * Pooled ReferencePriceConfigSet (money-schema template 82): the full reference price settings of one market with a
 * monotonic version. {@code mode} and {@code required} are the raw wire bytes, judged like every other field.
 */
public final class ReferencePriceConfigSetCommand {
    public long correlationId;
    public long configVersion;
    public int marketId;
    public int mode;
    public int sourceId;
    public long maxAgeUs;
    public int stepBps;
    public int stepConfirm;
    public long maxSkewUs;
    public int collarBps;
    public int required;
    public int haltBps;
    public int haltTrades;
}
