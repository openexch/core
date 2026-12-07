// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.domain;

/**
 * Node-local port, called on the apply thread after an accepted command changed the replicated config: the genesis
 * CoreConfig, every later accepted CoreConfig, CoreLimitsSet or RiskConfigSet, a SetMoneyJournal that changes the
 * switch, and the MeEngineConfig FRESH bind and accepted BUMPs. It decides nothing, and nothing it does reaches
 * replicated state. The apply thread waits for it, so an implementation must not block; the engine catches and
 * counts a throw. It is not called on order or money traffic, on a refused, duplicate or stale config record, or on
 * a snapshot restore. A call before the genesis (a SetMoneyJournal) sees configVersion 0.
 */
@FunctionalInterface
public interface ConfigAppliedListener {

    ConfigAppliedListener NONE = (recorded, logPosition, timestamp) -> { };

    /**
     * @param recorded    a live view of the recorded config, valid during this call only
     * @param logPosition the frame-end log position of the entry that applied it
     * @param timestamp   the cluster timestamp of that entry, in the cluster's time unit
     */
    void onConfigApplied(CoreConfigReportView recorded, long logPosition, long timestamp);
}
