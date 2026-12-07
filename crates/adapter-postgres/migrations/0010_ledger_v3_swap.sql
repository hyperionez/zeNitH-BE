ALTER TABLE events
  ADD COLUMN to_asset TEXT,
  ADD COLUMN to_quantity NUMERIC(28,18);

ALTER TABLE events
  ADD CONSTRAINT events_swap_fields_check CHECK (
    (type = 'SWAP' AND to_asset IS NOT NULL AND to_quantity IS NOT NULL)
    OR (type <> 'SWAP' AND to_asset IS NULL AND to_quantity IS NULL)
  ),
  ADD CONSTRAINT events_swap_rules_check CHECK (
    type <> 'SWAP' OR (
      asset IS NOT NULL
      AND quantity IS NOT NULL
      AND quantity > 0
      AND to_quantity > 0
      AND price_usd IS NULL
      AND hash_version = 2
      AND octet_length(asset) BETWEEN 1 AND 20
      AND asset COLLATE pg_c_utf8 ~ '^[0-9[:alpha:]]+$'
      AND asset COLLATE pg_c_utf8 !~ '[[:lower:]]'
      AND asset !~ '[ᅟᅠㅤﾠ]'
      AND (asset COLLATE "C" !~ '[A-Za-z]' OR asset COLLATE "C" ~ '^[A-Z0-9]+$')
      AND octet_length(to_asset) BETWEEN 1 AND 20
      AND to_asset COLLATE pg_c_utf8 ~ '^[0-9[:alpha:]]+$'
      AND to_asset COLLATE pg_c_utf8 !~ '[[:lower:]]'
      AND to_asset !~ '[ᅟᅠㅤﾠ]'
      AND (to_asset COLLATE "C" !~ '[A-Za-z]' OR to_asset COLLATE "C" ~ '^[A-Z0-9]+$')
      AND upper(asset COLLATE pg_c_utf8) <> 'USDT'
      AND upper(to_asset COLLATE pg_c_utf8) <> 'USDT'
      AND upper(to_asset COLLATE pg_c_utf8) <> upper(asset COLLATE pg_c_utf8)
      AND amount_usd > 0
      AND fee_usd >= 0
      AND fee_usd < amount_usd
    )
  ),
  ADD CONSTRAINT events_hash_version_check CHECK (
    hash_version IN (1, 2) AND (type <> 'SWAP' OR hash_version = 2)
  );

CREATE INDEX events_to_asset_idx ON events (lower(to_asset))
  WHERE to_asset IS NOT NULL;

CREATE FUNCTION forbid_decided_proposal_mutation() RETURNS trigger AS $$
BEGIN
  IF OLD.status <> 'PENDING' THEN
    RAISE EXCEPTION 'decided proposal % is immutable', OLD.id;
  END IF;
  RETURN NEW;
END; $$ LANGUAGE plpgsql;

CREATE TRIGGER proposals_no_update_after_decision
  BEFORE UPDATE ON proposals
  FOR EACH ROW EXECUTE FUNCTION forbid_decided_proposal_mutation();
