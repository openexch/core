// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.core.infrastructure.generated.DepositDecoder;
import com.openexchange.core.infrastructure.generated.QueryFeedPositionDecoder;
import com.openexchange.core.infrastructure.generated.RequestLedgerPageDecoder;
import com.openexchange.core.infrastructure.generated.SetMoneyJournalDecoder;
import com.openexchange.core.infrastructure.generated.WithdrawDecoder;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * A query is served before the genesis config and changes nothing, so the membership of the class is asserted
 * template by template: a mutating command taken for a query would be applied where commands are refused.
 */
public class CoreSbeDemuxerQueryTest {

    @Test
    public void readOnlyQueriesAreQueries() {
        assertTrue(CoreSbeDemuxer.isQuery(QueryFeedPositionDecoder.TEMPLATE_ID));
        assertTrue(CoreSbeDemuxer.isQuery(RequestLedgerPageDecoder.TEMPLATE_ID));
        assertTrue(CoreSbeDemuxer.isQuery(com.openexchange.core.infrastructure.generated.RequestHaltStateDecoder.TEMPLATE_ID));
        // v6: the core queries; their replies are
        // origin-scoped.
        assertTrue(CoreSbeDemuxer.isQuery(com.openexchange.core.infrastructure.generated.RequestOrderSnapshotDecoder.TEMPLATE_ID));
        assertTrue(CoreSbeDemuxer.isQuery(com.openexchange.core.infrastructure.generated.RequestPendingDispatchDecoder.TEMPLATE_ID));
        // v8: the three gateway queries
        assertTrue(CoreSbeDemuxer.isQuery(com.openexchange.core.infrastructure.generated.RequestOrderEventsDecoder.TEMPLATE_ID));
        assertTrue(CoreSbeDemuxer.isQuery(com.openexchange.core.infrastructure.generated.RequestUserBalancesDecoder.TEMPLATE_ID));
        assertTrue(CoreSbeDemuxer.isQuery(com.openexchange.core.infrastructure.generated.RequestCoreConfigDecoder.TEMPLATE_ID));
    }

    @Test
    public void mutatingCommandsAreNot() {
        assertFalse(CoreSbeDemuxer.isQuery(DepositDecoder.TEMPLATE_ID));
        assertFalse(CoreSbeDemuxer.isQuery(WithdrawDecoder.TEMPLATE_ID));
        assertFalse(CoreSbeDemuxer.isQuery(SetMoneyJournalDecoder.TEMPLATE_ID));
        assertFalse(CoreSbeDemuxer.isQuery(com.openexchange.core.infrastructure.generated.CreateOrderDecoder.TEMPLATE_ID));
        assertFalse(CoreSbeDemuxer.isQuery(com.openexchange.core.infrastructure.generated.CancelOrderDecoder.TEMPLATE_ID));
        assertFalse(CoreSbeDemuxer.isQuery(com.openexchange.core.infrastructure.generated.MeJournalTradeDecoder.TEMPLATE_ID));
        assertFalse(CoreSbeDemuxer.isQuery(com.openexchange.core.infrastructure.generated.RegisterSessionDecoder.TEMPLATE_ID));
        assertFalse(CoreSbeDemuxer.isQuery(com.openexchange.core.infrastructure.generated.OrderEntryGateDecoder.TEMPLATE_ID));
        // the limits record changes admission and snapshot bytes: an ADMIN command, never a query
        assertFalse(CoreSbeDemuxer.isQuery(com.openexchange.core.infrastructure.generated.CoreLimitsSetDecoder.TEMPLATE_ID));
    }

    /** A removed message is no ingress template: its frame is dropped and counted, whoever sends it. */
    @Test
    public void aRemovedMessageIsNotTaken() {
        for (final int removed : new int[] {8, 9, 31, 75}) {
            assertEquals("template " + removed, -1, CoreSbeDemuxer.blockLength(removed));
            assertFalse("template " + removed, CoreSbeDemuxer.isQuery(removed));
            assertFalse("template " + removed, CoreSbeDemuxer.servedBeforeConfig(removed));
        }
    }
}
