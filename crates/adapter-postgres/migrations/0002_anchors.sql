CREATE TYPE anchor_status AS ENUM ('PENDING','SUBMITTED','CONFIRMED','FAILED');

CREATE TABLE anchors (
  stream        SMALLINT NOT NULL CHECK (stream IN (0,1,2)),
  batch_id      BIGINT NOT NULL,
  from_seq      BIGINT NOT NULL,
  to_seq        BIGINT NOT NULL,
  merkle_root   BYTEA NOT NULL,
  head_hash     BYTEA NOT NULL,
  chain_id      BIGINT NOT NULL,
  contract      TEXT NOT NULL,
  tx_hash       TEXT,
  block_number  BIGINT,
  block_time    TIMESTAMPTZ,
  status        anchor_status NOT NULL,
  error         TEXT,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (stream, batch_id),
  CHECK (from_seq <= to_seq)
);

CREATE TABLE anchor_prices (
  stream        SMALLINT NOT NULL,
  batch_id      BIGINT NOT NULL,
  perp_index    INTEGER NOT NULL,
  raw_oracle_px BIGINT,
  PRIMARY KEY (stream, batch_id, perp_index)
);
