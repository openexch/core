/* Generated SBE (Simple Binary Encoding) message codecs.*/
/**
 * OMS + ledger core schema (money-schema v14): balances, holds, settlement, order lifecycle, ME feed, admin, session, gateway queries, the genesis id on the query replies, the replicated wire ceiling, fill economics on the order event, a new clientOrderId on amend; v12 removes the manual hold and release commands and the legacy settle templates; v14 adds the outside price per market (81, 82, 119), who halted a market, and the check a core makes after a leader change before it takes orders (83, 84, 120). There is no v13. All amounts are 8dp fixed-point int64. Every instant is epoch microseconds of cluster time (a name ending in Us); a duration is named in its unit (requestTtlMs). One schema, one demuxer, one version range gate under the recorded ceiling.
 */
package com.openexchange.core.infrastructure.generated;
