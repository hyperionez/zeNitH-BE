CREATE TABLE correlation_snapshots (
  snapshot_id     UUID PRIMARY KEY,
  as_of_date      DATE NOT NULL UNIQUE,
  model_run_id    UUID NOT NULL REFERENCES model_runs(run_id),
  method          TEXT NOT NULL CHECK (method ~ '^[a-z0-9_.-]{1,64}$'),
  assets          TEXT[] NOT NULL CHECK (cardinality(assets) BETWEEN 2 AND 64),
  asset_tiers     TEXT[] NOT NULL CHECK (cardinality(asset_tiers) = cardinality(assets)),
  matrix_upper    DOUBLE PRECISION[] NOT NULL,
  fallback_reason TEXT NULL CHECK (fallback_reason IS NULL OR (length(fallback_reason) BETWEEN 1 AND 128)),
  metadata        JSONB NOT NULL DEFAULT '{}'::jsonb
                  CHECK (jsonb_typeof(metadata) = 'object' AND pg_column_size(metadata) < 8192),
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  CHECK (cardinality(matrix_upper) = cardinality(assets) * (cardinality(assets) - 1) / 2)
);

CREATE FUNCTION validate_correlation_snapshot() RETURNS trigger AS $$
DECLARE
  idx INTEGER;
  val DOUBLE PRECISION;
  sym TEXT;
  prev_sym TEXT := NULL;
  tier TEXT;
BEGIN
  FOR idx IN 1..cardinality(NEW.assets) LOOP
    sym := NEW.assets[idx];
    IF sym IS NULL OR sym !~ '^[A-Z0-9]{1,20}$' THEN
      RAISE EXCEPTION 'correlation_snapshots.assets[%] is invalid', idx;
    END IF;
    IF prev_sym IS NOT NULL AND sym <= prev_sym THEN
      RAISE EXCEPTION 'correlation_snapshots.assets must be strictly sorted and unique';
    END IF;
    prev_sym := sym;
    tier := NEW.asset_tiers[idx];
    IF tier IS NULL OR tier NOT IN ('core', 'short_history') THEN
      RAISE EXCEPTION 'correlation_snapshots.asset_tiers[%] is invalid', idx;
    END IF;
  END LOOP;
  FOR idx IN 1..cardinality(NEW.matrix_upper) LOOP
    val := NEW.matrix_upper[idx];
    IF val IS NULL OR val = 'NaN'::double precision OR val < -1.0 OR val > 1.0 THEN
      RAISE EXCEPTION 'correlation_snapshots.matrix_upper[%] out of [-1, 1]', idx;
    END IF;
  END LOOP;
  RETURN NEW;
END; $$ LANGUAGE plpgsql;

CREATE TRIGGER correlation_snapshots_validate
  BEFORE INSERT OR UPDATE ON correlation_snapshots
  FOR EACH ROW EXECUTE FUNCTION validate_correlation_snapshot();
