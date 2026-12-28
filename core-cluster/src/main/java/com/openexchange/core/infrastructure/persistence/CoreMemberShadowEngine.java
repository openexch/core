// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.journal.JournalTail;
import com.openexchange.cluster.member.MemberShadowEngine;
import com.openexchange.cluster.shadow.ShadowSelfCheck;
import com.openexchange.core.infrastructure.journal.MoneyJournalTail;
import com.openexchange.core.replica.ApplierSelfCheck;

/** The core's half of a member's shadow mode: its id, its name, the scratch self-check and the money journal's tail. */
final class CoreMemberShadowEngine implements MemberShadowEngine {

    static final CoreMemberShadowEngine INSTANCE = new CoreMemberShadowEngine();

    private CoreMemberShadowEngine() {
    }

    @Override
    public int engineId() {
        return CoreLogApplier.ENGINE_ID_CORE;
    }

    @Override
    public String name() {
        return "core";
    }

    @Override
    public ShadowSelfCheck selfCheck(final String logPrefix) {
        return new ApplierSelfCheck(logPrefix);
    }

    @Override
    public JournalTail.Memory journalTail() {
        return MoneyJournalTail.memory();
    }
}
