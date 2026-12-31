CREATE TABLE experiment_records (
  seq            BIGINT PRIMARY KEY CHECK (seq > 0),
  record_id      UUID NOT NULL UNIQUE,
  created_at     TIMESTAMPTZ NOT NULL,
  experiment_id  TEXT NOT NULL CHECK (experiment_id ~ '^[a-z0-9][a-z0-9._-]{1,63}$'),
  kind           TEXT NOT NULL CHECK (kind IN ('preregistration', 'result', 'amendment')),
  protocol_hash  BYTEA NOT NULL CHECK (octet_length(protocol_hash) = 32),
  testset_hash   BYTEA CHECK (testset_hash IS NULL OR octet_length(testset_hash) = 32),
  git_commit     TEXT NOT NULL CHECK (git_commit ~ '^[A-Za-z0-9._-]{1,64}$'),
  note           TEXT NOT NULL CHECK (length(note) <= 2000),
  hash_version   SMALLINT NOT NULL DEFAULT 1 CHECK (hash_version = 1),
  salt           BYTEA NOT NULL CHECK (octet_length(salt) = 32),
  leaf_hash      BYTEA NOT NULL CHECK (octet_length(leaf_hash) = 32),
  chain_hash     BYTEA NOT NULL CHECK (octet_length(chain_hash) = 32)
);

CREATE FUNCTION require_next_experiment_seq() RETURNS trigger AS $$
DECLARE
  expected_seq BIGINT := COALESCE((SELECT max(seq) FROM experiment_records), 0) + 1;
BEGIN
  IF NEW.seq IS DISTINCT FROM expected_seq THEN
    RAISE EXCEPTION 'experiment_records.seq must be %, got %', expected_seq, NEW.seq;
  END IF;
  RETURN NEW;
END; $$ LANGUAGE plpgsql;

CREATE TRIGGER experiment_records_next_seq BEFORE INSERT ON experiment_records
  FOR EACH ROW EXECUTE FUNCTION require_next_experiment_seq();
CREATE TRIGGER experiment_records_no_update_delete BEFORE UPDATE OR DELETE ON experiment_records
  FOR EACH ROW EXECUTE FUNCTION forbid_mutation();
CREATE TRIGGER experiment_records_no_truncate BEFORE TRUNCATE ON experiment_records
  FOR EACH STATEMENT EXECUTE FUNCTION forbid_mutation();
