CREATE TABLE forecasts (
  seq           BIGINT PRIMARY KEY CHECK (seq > 0),
  forecast_id   UUID NOT NULL UNIQUE,
  created_at    TIMESTAMPTZ NOT NULL,
  model_run_id  UUID NOT NULL REFERENCES model_runs(run_id),
  asset         TEXT NOT NULL CHECK (asset ~ '^[A-Z0-9]{1,20}$'),
  target        TEXT NOT NULL CHECK (target ~ '^[a-z0-9_]{1,32}$'),
  value         TEXT NOT NULL CHECK (value ~ '^([0-9]{1,16}\.[0-9]{12}|[a-z0-9_]{1,32})$'),
  valid_from    TIMESTAMPTZ NOT NULL,
  valid_to      TIMESTAMPTZ NOT NULL,
  hash_version  SMALLINT NOT NULL DEFAULT 1 CHECK (hash_version = 1),
  salt          BYTEA NOT NULL CHECK (octet_length(salt) = 32),
  leaf_hash     BYTEA NOT NULL CHECK (octet_length(leaf_hash) = 32),
  chain_hash    BYTEA NOT NULL CHECK (octet_length(chain_hash) = 32),
  CHECK (valid_from < valid_to),
  UNIQUE (asset, target, valid_from)
);

CREATE FUNCTION require_next_forecast_seq() RETURNS trigger AS $$
DECLARE
  expected_seq BIGINT := COALESCE((SELECT max(seq) FROM forecasts), 0) + 1;
BEGIN
  IF NEW.seq IS DISTINCT FROM expected_seq THEN
    RAISE EXCEPTION 'forecasts.seq must be %, got %', expected_seq, NEW.seq;
  END IF;
  RETURN NEW;
END; $$ LANGUAGE plpgsql;

CREATE TRIGGER forecasts_next_seq BEFORE INSERT ON forecasts
  FOR EACH ROW EXECUTE FUNCTION require_next_forecast_seq();
CREATE TRIGGER forecasts_no_update_delete BEFORE UPDATE OR DELETE ON forecasts
  FOR EACH ROW EXECUTE FUNCTION forbid_mutation();
CREATE TRIGGER forecasts_no_truncate BEFORE TRUNCATE ON forecasts
  FOR EACH STATEMENT EXECUTE FUNCTION forbid_mutation();

CREATE TABLE forecast_assets (
  asset       TEXT PRIMARY KEY CHECK (asset ~ '^[A-Z0-9]{1,20}$'),
  updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
