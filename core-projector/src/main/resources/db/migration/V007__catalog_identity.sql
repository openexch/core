-- SPDX-License-Identifier: Apache-2.0
-- Empty for fixed markets. The identity and the matching asset map are
-- installed in one transaction before the first journal replay.
CREATE TABLE money_catalog (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    genesis_id BIGINT NOT NULL CHECK (genesis_id > 0),
    asset_count INTEGER NOT NULL CHECK (asset_count BETWEEN 2 AND 64)
);
GRANT SELECT ON money_catalog TO oe_money_check_reader;
