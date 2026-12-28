// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.domain.commands;

import com.openexchange.core.domain.commands.CoreConfigCommand.AssetDef;
import com.openexchange.core.domain.commands.CoreConfigCommand.MarketDef;

/**
 * AddMarket (78): one market for the recorded catalog, the assets it brings, and its first risk record.
 *
 * @param correlationId         echoed in the reply
 * @param genesisId             the genesis the sender means
 * @param expectedConfigVersion the recorded config version the sender decided on
 * @param market                the new row
 * @param newAssets             the assets the catalog does not have yet, in the order of their ids; empty when it has both
 * @param risk                  version 1 of the market's risk record
 * @param examplePrice          with {@code exampleQuantity} one order that passes every limit; checked, never placed
 */
public record AddMarketCommand(long correlationId, long genesisId, long expectedConfigVersion, MarketDef market,
                               AssetDef[] newAssets, RiskConfigSetCommand risk, long examplePrice, long exampleQuantity) {
}
