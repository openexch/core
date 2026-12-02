/* Generated SBE (Simple Binary Encoding) message codecs.*/
/**
 * OMS + ledger core schema (money-schema v12): balances, holds, settlement, order lifecycle, ME feed, admin, session, gateway queries, the genesis id on the query replies, the replicated wire ceiling, fill economics on the order event, a new clientOrderId on amend; v12 removes the manual hold and release commands and the legacy settle templates. All amounts are 8dp fixed-point int64. Every instant is epoch microseconds of cluster time (a name ending in Us); a duration is named in its unit (requestTtlMs). One schema, one demuxer, one version range gate under the recorded ceiling.
 */
package com.openexchange.core.infrastructure.generated;
