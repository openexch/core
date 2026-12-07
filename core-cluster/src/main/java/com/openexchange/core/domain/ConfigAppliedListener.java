// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.domain;

/**
 * Node-local port: told on the apply thread each time an accepted config command changed the recorded config (the
 * genesis CoreConfig and every later accepted CoreConfig, CoreLimitsSet, RiskConfigSet or SetMoneyJournal change, and the ME binding's FRESH and BUMP records). It decides nothing and
 * nothing it does reaches replicated state; an implementation must not block (a throw is caught and counted by the
 * engine) (the apply thread
 * waits for it). Never called on order or money traffic, on a refused, duplicate or stale config, or on a restore.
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
