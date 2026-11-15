CREATE EXTENSION IF NOT EXISTS vector;

CREATE TYPE event_type AS ENUM
  ('BUY','SELL','DEPOSIT','WITHDRAW','LOSS','PROFIT','REVERSAL',
   'FIAT_BUY','FIAT_SELL','AIRDROP','COIN_LOSS');

CREATE TABLE events (
  seq           BIGINT PRIMARY KEY,
  event_id      UUID NOT NULL UNIQUE,
  type          event_type NOT NULL,
  occurred_at   TIMESTAMPTZ NOT NULL,
  recorded_at   TIMESTAMPTZ NOT NULL,
  asset         TEXT,
  quantity      NUMERIC(28,18),
  price_usd     NUMERIC(28,8),
  amount_usd    NUMERIC(28,8) NOT NULL,
  fee_usd       NUMERIC(28,8) NOT NULL DEFAULT 0,
  source        TEXT NOT NULL,
  note          TEXT,
  reverses_seq  BIGINT REFERENCES events(seq),
  hash_version  SMALLINT NOT NULL DEFAULT 1,
  salt          BYTEA NOT NULL CHECK (octet_length(salt) = 32),
  leaf_hash     BYTEA NOT NULL CHECK (octet_length(leaf_hash) = 32),
  chain_hash    BYTEA NOT NULL CHECK (octet_length(chain_hash) = 32),
  CHECK ((type = 'REVERSAL') = (reverses_seq IS NOT NULL)),
  CHECK (type NOT IN ('LOSS','PROFIT','REVERSAL','AIRDROP','COIN_LOSS') OR note IS NOT NULL)
);

CREATE UNIQUE INDEX events_reversed_once ON events(reverses_seq)
  WHERE reverses_seq IS NOT NULL;

CREATE FUNCTION forbid_mutation() RETURNS trigger AS $$
BEGIN
  RAISE EXCEPTION '% is append-only', TG_TABLE_NAME;
END; $$ LANGUAGE plpgsql;

CREATE TRIGGER events_no_update_delete BEFORE UPDATE OR DELETE ON events
  FOR EACH ROW EXECUTE FUNCTION forbid_mutation();
CREATE TRIGGER events_no_truncate BEFORE TRUNCATE ON events
  FOR EACH STATEMENT EXECUTE FUNCTION forbid_mutation();
