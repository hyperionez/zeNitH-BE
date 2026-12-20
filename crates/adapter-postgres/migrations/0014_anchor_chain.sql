CREATE TABLE anchor_settings (
  singleton     BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
  rpc_url       TEXT NOT NULL CHECK (length(rpc_url) BETWEEN 1 AND 1024 AND rpc_url ~ '^https?://[^[:space:][:cntrl:]]+$'),
  chain_id      BIGINT NOT NULL CHECK (chain_id > 0),
  contract      TEXT NOT NULL CHECK (contract ~ '^0x[0-9a-f]{40}$' AND contract <> '0x0000000000000000000000000000000000000000'),
  perp_indices  BIGINT[] NOT NULL DEFAULT '{}'
                CHECK (cardinality(perp_indices) <= 16
                       AND array_position(perp_indices, NULL) IS NULL
                       AND 0 <= ALL (perp_indices)
                       AND 4294967295 >= ALL (perp_indices)),
  updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

ALTER TABLE anchor_prices DROP CONSTRAINT anchor_prices_pkey;
ALTER TABLE anchors DROP CONSTRAINT anchors_pkey;

ALTER TABLE anchors
  ADD CONSTRAINT anchors_pkey PRIMARY KEY (chain_id, contract, stream, batch_id),
  ADD CONSTRAINT anchors_batch_id_positive CHECK (batch_id >= 1),
  ADD CONSTRAINT anchors_from_seq_positive CHECK (from_seq >= 1),
  ADD CONSTRAINT anchors_chain_id_positive CHECK (chain_id > 0),
  ADD CONSTRAINT anchors_contract_format CHECK (contract ~ '^0x[0-9a-f]{40}$' AND contract <> '0x0000000000000000000000000000000000000000'),
  ADD CONSTRAINT anchors_hash_lengths CHECK (length(merkle_root) = 32 AND length(head_hash) = 32),
  ADD CONSTRAINT anchors_tx_hash_format CHECK (tx_hash IS NULL OR tx_hash ~ '^0x[0-9a-f]{64}$'),
  ADD CONSTRAINT anchors_block_number_positive CHECK (block_number IS NULL OR block_number >= 0),
  ADD CONSTRAINT anchors_error_length CHECK (error IS NULL OR length(error) <= 500),
  ADD CONSTRAINT anchors_status_fields CHECK (
    (status = 'PENDING' AND tx_hash IS NULL AND block_number IS NULL)
    OR (status = 'SUBMITTED' AND tx_hash IS NOT NULL AND block_number IS NULL)
    OR (status = 'CONFIRMED' AND block_number IS NOT NULL)
    OR (status = 'FAILED' AND block_number IS NULL)
  );

ALTER TABLE anchor_prices
  ADD COLUMN chain_id BIGINT NOT NULL,
  ADD COLUMN contract TEXT NOT NULL,
  ALTER COLUMN perp_index TYPE BIGINT,
  ALTER COLUMN raw_oracle_px TYPE NUMERIC(20,0),
  ADD CONSTRAINT anchor_prices_pkey PRIMARY KEY (chain_id, contract, stream, batch_id, perp_index),
  ADD CONSTRAINT anchor_prices_anchor_fkey FOREIGN KEY (chain_id, contract, stream, batch_id)
    REFERENCES anchors (chain_id, contract, stream, batch_id),
  ADD CONSTRAINT anchor_prices_perp_index_range CHECK (perp_index BETWEEN 0 AND 4294967295),
  ADD CONSTRAINT anchor_prices_raw_px_range
    CHECK (raw_oracle_px IS NULL OR raw_oracle_px BETWEEN 0 AND 18446744073709551615);

CREATE FUNCTION anchors_guard_confirmed() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  IF OLD.status = 'CONFIRMED' THEN
    RAISE EXCEPTION 'anchor terkonfirmasi tidak boleh diubah' USING ERRCODE = 'check_violation';
  END IF;
  IF TG_OP = 'DELETE' THEN
    RETURN OLD;
  END IF;
  RETURN NEW;
END;
$$;

CREATE TRIGGER anchors_confirmed_immutable
  BEFORE UPDATE OR DELETE ON anchors
  FOR EACH ROW EXECUTE FUNCTION anchors_guard_confirmed();

CREATE TRIGGER anchors_no_truncate BEFORE TRUNCATE ON anchors
  FOR EACH STATEMENT EXECUTE FUNCTION forbid_mutation();

CREATE TRIGGER anchor_prices_no_update_delete BEFORE UPDATE OR DELETE ON anchor_prices
  FOR EACH ROW EXECUTE FUNCTION forbid_mutation();

CREATE TRIGGER anchor_prices_no_truncate BEFORE TRUNCATE ON anchor_prices
  FOR EACH STATEMENT EXECUTE FUNCTION forbid_mutation();
