CREATE TABLE price_history_1h (
  asset       TEXT NOT NULL CHECK (asset ~ '^[A-Z0-9]{1,20}$'),
  hour_start  TIMESTAMPTZ NOT NULL CHECK (extract(epoch FROM hour_start) % 3600 = 0),
  open        NUMERIC(28,18) NOT NULL CHECK (open > 0 AND open <> 'NaN'),
  high        NUMERIC(28,18) NOT NULL CHECK (high > 0 AND high <> 'NaN'),
  low         NUMERIC(28,18) NOT NULL CHECK (low > 0 AND low <> 'NaN'),
  close       NUMERIC(28,18) NOT NULL CHECK (close > 0 AND close <> 'NaN'),
  volume      NUMERIC(38,18) NOT NULL CHECK (volume >= 0 AND volume <> 'NaN'),
  source      TEXT NOT NULL CHECK (source ~ '^[a-z0-9_-]{1,32}$'),
  fetched_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (asset, hour_start),
  CHECK (low <= high AND low <= open AND low <= close AND high >= open AND high >= close)
);

CREATE TABLE model_runs (
  run_id         UUID PRIMARY KEY,
  task           TEXT NOT NULL CHECK (task ~ '^[a-z0-9_]{1,32}$'),
  model          TEXT NOT NULL CHECK (model ~ '^[a-z0-9_.-]{1,64}$'),
  asset          TEXT NOT NULL CHECK (asset ~ '^[A-Z0-9]{1,20}$'),
  horizon_days   SMALLINT NOT NULL CHECK (horizon_days BETWEEN 1 AND 30),
  params         JSONB NOT NULL CHECK (jsonb_typeof(params) = 'object' AND pg_column_size(params) < 16384),
  data_snapshot  BYTEA NOT NULL CHECK (octet_length(data_snapshot) = 32),
  git_commit     TEXT NOT NULL CHECK (git_commit ~ '^[A-Za-z0-9._-]{1,64}$'),
  metrics        JSONB NOT NULL CHECK (jsonb_typeof(metrics) = 'object' AND pg_column_size(metrics) < 65536),
  champion       BOOLEAN NOT NULL DEFAULT FALSE,
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX model_runs_champion_idx ON model_runs (task, asset, horizon_days, created_at DESC)
  WHERE champion;
