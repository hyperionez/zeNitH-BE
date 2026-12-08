CREATE TABLE exchange_fills (
  id                TEXT PRIMARY KEY CHECK (length(btrim(id)) BETWEEN 1 AND 160),
  exchange          TEXT NOT NULL CHECK (exchange IN ('bybit', 'binance')),
  ingest_channel    TEXT NOT NULL CHECK (ingest_channel IN ('api', 'csv')),
  account_scope     TEXT NOT NULL CHECK (account_scope IN ('unified', 'fund', 'spot', 'unknown')),
  kind              TEXT NOT NULL CHECK (kind IN (
                      'trade', 'deposit', 'withdraw', 'convert',
                      'internal_transfer', 'distribution', 'other'
                    )),
  external_order_id TEXT CHECK (external_order_id IS NULL OR length(external_order_id) <= 128),
  external_exec_id  TEXT CHECK (external_exec_id IS NULL OR length(external_exec_id) <= 128),
  occurred_at       TIMESTAMPTZ NOT NULL,
  asset             TEXT NOT NULL CHECK (length(btrim(asset)) BETWEEN 1 AND 32),
  quote_asset       TEXT CHECK (quote_asset IS NULL OR length(btrim(quote_asset)) BETWEEN 1 AND 32),
  side              TEXT CHECK (side IS NULL OR side IN ('BUY', 'SELL')),
  quantity          NUMERIC(28,18) NOT NULL CHECK (quantity >= 0),
  price_usd         NUMERIC(28,8) CHECK (price_usd IS NULL OR price_usd >= 0),
  amount_usd        NUMERIC(28,8) CHECK (amount_usd IS NULL OR amount_usd >= 0),
  fee               NUMERIC(28,18) NOT NULL DEFAULT 0 CHECK (fee >= 0),
  fee_asset         TEXT CHECK (fee_asset IS NULL OR length(btrim(fee_asset)) BETWEEN 1 AND 32),
  raw               JSONB NOT NULL CHECK (jsonb_typeof(raw) = 'object'
                                          AND pg_column_size(raw) < 32768),
  imported_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX exchange_fills_occurred_idx ON exchange_fills (exchange, occurred_at DESC);
CREATE INDEX exchange_fills_order_idx ON exchange_fills (exchange, external_order_id)
  WHERE external_order_id IS NOT NULL;
CREATE INDEX exchange_fills_kind_idx ON exchange_fills (exchange, kind, occurred_at DESC);

CREATE TRIGGER exchange_fills_no_update_delete BEFORE UPDATE OR DELETE ON exchange_fills
  FOR EACH ROW EXECUTE FUNCTION forbid_mutation();
CREATE TRIGGER exchange_fills_no_truncate BEFORE TRUNCATE ON exchange_fills
  FOR EACH STATEMENT EXECUTE FUNCTION forbid_mutation();

CREATE TABLE exchange_sync_cursors (
  exchange    TEXT NOT NULL CHECK (exchange IN ('bybit', 'binance')),
  stream      TEXT NOT NULL CHECK (stream IN (
                'spot_executions', 'uta_tx_log', 'deposits',
                'internal_deposits', 'withdrawals', 'convert',
                'wallet_balances', 'csv_import'
              )),
  synced_from TIMESTAMPTZ NOT NULL,
  synced_to   TIMESTAMPTZ NOT NULL,
  last_cursor TEXT CHECK (last_cursor IS NULL OR length(last_cursor) <= 512),
  updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (exchange, stream),
  CHECK (synced_from <= synced_to)
);

CREATE TABLE exchange_balance_snapshots (
  id            UUID PRIMARY KEY,
  exchange      TEXT NOT NULL CHECK (exchange IN ('bybit', 'binance')),
  account_scope TEXT NOT NULL CHECK (account_scope IN ('unified', 'fund', 'spot')),
  captured_at   TIMESTAMPTZ NOT NULL,
  balances      JSONB NOT NULL CHECK (jsonb_typeof(balances) = 'object'
                                      AND pg_column_size(balances) < 65536),
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX exchange_balance_snapshots_latest_idx
  ON exchange_balance_snapshots (exchange, account_scope, captured_at DESC);

CREATE TRIGGER exchange_balance_snapshots_no_update_delete
  BEFORE UPDATE OR DELETE ON exchange_balance_snapshots
  FOR EACH ROW EXECUTE FUNCTION forbid_mutation();
CREATE TRIGGER exchange_balance_snapshots_no_truncate
  BEFORE TRUNCATE ON exchange_balance_snapshots
  FOR EACH STATEMENT EXECUTE FUNCTION forbid_mutation();

CREATE TABLE reconciliation_resolutions (
  finding_fingerprint TEXT PRIMARY KEY CHECK (length(finding_fingerprint) = 64),
  status              TEXT NOT NULL CHECK (status IN ('IGNORED', 'RESOLVED')),
  note                TEXT NOT NULL CHECK (length(btrim(note)) BETWEEN 1 AND 500),
  proposal_batch_id   UUID,
  created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

ALTER TABLE proposals DROP CONSTRAINT IF EXISTS proposals_source_check;
ALTER TABLE proposals ADD CONSTRAINT proposals_source_check
  CHECK (source IN (
    'proposal:assistant', 'proposal:mcp', 'proposal:reconciliation',
    'import:csv', 'import:screenshot'
  ));

ALTER TABLE proposals
  ADD COLUMN reconciliation_fingerprint TEXT
    CHECK (reconciliation_fingerprint IS NULL OR length(reconciliation_fingerprint) = 64);

CREATE INDEX proposals_pending_recon_fp_idx
  ON proposals (reconciliation_fingerprint)
  WHERE status = 'PENDING' AND reconciliation_fingerprint IS NOT NULL;
