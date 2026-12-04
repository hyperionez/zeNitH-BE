CREATE TABLE proposals (
  id             UUID PRIMARY KEY,
  batch_id       UUID NOT NULL,
  batch_ord      INTEGER NOT NULL CHECK (batch_ord >= 0),
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  decided_at     TIMESTAMPTZ,
  source         TEXT NOT NULL CHECK (source IN (
                   'proposal:assistant', 'proposal:mcp',
                   'import:csv', 'import:screenshot'
                 )),
  draft          JSONB NOT NULL CHECK (jsonb_typeof(draft) = 'object'
                                       AND pg_column_size(draft) < 16384),
  rationale      TEXT NOT NULL CHECK (length(btrim(rationale)) BETWEEN 1 AND 2000),
  warnings       JSONB NOT NULL DEFAULT '[]'::jsonb
                 CHECK (jsonb_typeof(warnings) = 'array'
                        AND pg_column_size(warnings) < 8192),
  status         TEXT NOT NULL CHECK (status IN ('PENDING', 'APPROVED', 'REJECTED')),
  resulting_seq  BIGINT REFERENCES events(seq),
  CONSTRAINT proposals_batch_ord_unique UNIQUE (batch_id, batch_ord),
  CONSTRAINT proposals_approved_has_seq CHECK ((status = 'APPROVED') = (resulting_seq IS NOT NULL)),
  CONSTRAINT proposals_decided_timestamp CHECK ((status = 'PENDING') = (decided_at IS NULL))
);

CREATE INDEX proposals_status_created_idx ON proposals (status, created_at DESC);
CREATE INDEX proposals_batch_idx ON proposals (batch_id, batch_ord);

CREATE TABLE llm_cache (
  key           BYTEA PRIMARY KEY CHECK (octet_length(key) = 32),
  intent        TEXT NOT NULL CHECK (length(intent) BETWEEN 1 AND 64),
  params        JSONB NOT NULL CHECK (jsonb_typeof(params) = 'object'
                                      AND pg_column_size(params) < 8192),
  data_version  BYTEA NOT NULL CHECK (octet_length(data_version) = 32),
  model         TEXT NOT NULL CHECK (length(model) BETWEEN 1 AND 128),
  answer        JSONB NOT NULL CHECK (jsonb_typeof(answer) = 'object'
                                      AND pg_column_size(answer) < 65536),
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX llm_cache_data_version_idx ON llm_cache (data_version);
CREATE INDEX llm_cache_created_idx ON llm_cache (created_at DESC);

CREATE TABLE llm_calls (
  id                  UUID PRIMARY KEY,
  created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
  provider            TEXT NOT NULL CHECK (length(provider) BETWEEN 1 AND 32),
  model               TEXT NOT NULL CHECK (length(model) BETWEEN 1 AND 128),
  operation           TEXT NOT NULL CHECK (operation IN (
                        'canonicalize', 'chat', 'import_csv',
                        'import_screenshot', 'categorize'
                      )),
  effort              TEXT CHECK (effort IS NULL OR length(effort) BETWEEN 1 AND 32),
  cache_hit           BOOLEAN NOT NULL,
  input_tokens        INTEGER CHECK (input_tokens IS NULL OR input_tokens >= 0),
  output_tokens       INTEGER CHECK (output_tokens IS NULL OR output_tokens >= 0),
  cache_read_tokens   INTEGER CHECK (cache_read_tokens IS NULL OR cache_read_tokens >= 0),
  cache_write_tokens  INTEGER CHECK (cache_write_tokens IS NULL OR cache_write_tokens >= 0),
  latency_ms          INTEGER CHECK (latency_ms IS NULL OR latency_ms >= 0),
  status              TEXT NOT NULL CHECK (status IN ('ok', 'rate_limited', 'error'))
);

CREATE INDEX llm_calls_created_idx ON llm_calls (created_at DESC);

ALTER TABLE asset_categories
  ADD COLUMN source TEXT NOT NULL DEFAULT 'coingecko'
    CHECK (source IN ('coingecko', 'llm', 'manual'));
