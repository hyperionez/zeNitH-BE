CREATE TABLE market_anomalies (
  anomaly_id      UUID PRIMARY KEY,
  asset           TEXT NOT NULL CHECK (asset ~ '^[A-Z0-9]{1,20}$'),
  day             DATE NOT NULL,
  signal          TEXT NOT NULL CHECK (signal IN ('abs_return', 'variance_surprise')),
  method          TEXT NOT NULL CHECK (method IN ('spot', 'dspot')),
  observed_value  DOUBLE PRECISION NOT NULL
                  CHECK (observed_value >= 0.0 AND observed_value <> 'NaN'::double precision
                         AND observed_value <> 'Infinity'::double precision),
  threshold_zq    DOUBLE PRECISION NOT NULL
                  CHECK (threshold_zq > 0.0 AND threshold_zq <> 'NaN'::double precision
                         AND threshold_zq <> 'Infinity'::double precision),
  target_q        DOUBLE PRECISION NOT NULL
                  CHECK (target_q > 0.0 AND target_q < 0.5 AND target_q <> 'NaN'::double precision),
  excess_ratio    DOUBLE PRECISION NOT NULL
                  CHECK (excess_ratio >= 1.0 AND excess_ratio <> 'NaN'::double precision
                         AND excess_ratio <> 'Infinity'::double precision),
  direction       TEXT NULL CHECK (direction IS NULL OR direction IN ('up', 'down')),
  model_run_id    UUID NOT NULL REFERENCES model_runs(run_id),
  detected_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (asset, day, signal),
  CHECK (
    (signal = 'abs_return' AND direction IS NOT NULL)
    OR (signal = 'variance_surprise' AND direction IS NULL)
  )
);

CREATE INDEX market_anomalies_day_idx
  ON market_anomalies (day DESC, asset);
