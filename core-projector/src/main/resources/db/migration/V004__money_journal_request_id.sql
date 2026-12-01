-- SPDX-License-Identifier: Apache-2.0
-- The requestId of every projected deposit and withdrawal. Applied by hand after V003, like V001 to V003, as the
-- projector's own login (the owner of money_journal), in one transaction. The projector of this build writes these
-- columns: it refuses to project into a schema without them.
--
-- The core money journal (money-journal-schema.xml, schema id=3, version 2) carries on JournalDeposit and
-- JournalWithdraw the 128-bit requestId of the Deposit or Withdraw command that applied the movement, as two int64
-- halves (requestIdHigh, requestIdLow). The core remembers a requestId for one TTL only; after that the journal, and
-- this history while retention keeps the row, are what tell a rail adapter whether a request it sent was applied.
-- 0/0 is what the journal says for a command that carried no requestId (a trusted tool session; the gateway and
-- treasury boundaries refuse 0/0 before the engine): stored as 0/0, never as NULL.
--
-- Both columns are a function of the journal bytes, so they are part of the projector's comparison of a record it
-- receives again and of its canonical dump.
--
-- A deposit or withdrawal row must carry both halves; an opening or settle row carries neither. The check refuses
-- this migration on a database that holds deposit or withdrawal rows projected before the journal carried the
-- requestId: those rows come from a journal of the previous layout, which the clean genesis does not carry over.
-- Project the new journal into an empty history instead.
ALTER TABLE money_journal
    ADD COLUMN request_id_high BIGINT,
    ADD COLUMN request_id_low  BIGINT;

ALTER TABLE money_journal
    ADD CONSTRAINT money_journal_request_id_by_type CHECK (
        CASE WHEN movement_type IN (2, 3) THEN request_id_high IS NOT NULL AND request_id_low IS NOT NULL
             ELSE request_id_high IS NULL AND request_id_low IS NULL
        END);

-- A request is one user's (the core's requestId table is keyed by user and requestId): find a deposit or withdrawal
-- by the user and the requestId it carried.
CREATE INDEX idx_money_journal_request_id ON money_journal (user_id, request_id_high, request_id_low)
    WHERE movement_type IN (2, 3);
