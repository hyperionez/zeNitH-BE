CREATE TABLE regime_snapshots (
  snapshot_id   UUID PRIMARY KEY,
  as_of_date    DATE NOT NULL,
  asset         TEXT NOT NULL CHECK (asset ~ '^[A-Z0-9]{1,20}$'),
  model_run_id  UUID NOT NULL REFERENCES model_runs(run_id),
  method        TEXT NOT NULL CHECK (method ~ '^[a-z0-9_.-]{1,64}$'),
  state_count   SMALLINT NOT NULL CHECK (state_count IN (2, 3)),
  state_label   TEXT NOT NULL CHECK (state_label IN ('calm', 'bull', 'stress')),
  stress_prob   DOUBLE PRECISION NOT NULL
                CHECK (stress_prob >= 0.0 AND stress_prob <= 1.0 AND stress_prob <> 'NaN'::double precision),
  state_probs   JSONB NOT NULL
                CHECK (jsonb_typeof(state_probs) = 'object' AND pg_column_size(state_probs) < 1024),
  jump_penalty  DOUBLE PRECISION NULL
                CHECK (jump_penalty IS NULL OR (jump_penalty >= 0.0 AND jump_penalty <> 'NaN'::double precision
                       AND jump_penalty <> 'Infinity'::double precision)),
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (asset, as_of_date)
);

CREATE INDEX regime_snapshots_asset_date_idx
  ON regime_snapshots (asset, as_of_date DESC);
