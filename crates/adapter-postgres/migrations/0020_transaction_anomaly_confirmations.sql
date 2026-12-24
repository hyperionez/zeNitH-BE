CREATE TABLE transaction_anomaly_confirmations (
  event_seq     BIGINT NOT NULL REFERENCES events(seq) CHECK (event_seq >= 1),
  anomaly_code  TEXT NOT NULL CHECK (anomaly_code IN (
                  'price_deviation', 'excessive_fee', 'near_duplicate', 'ecod_outlier'
                )),
  status        TEXT NOT NULL CHECK (status IN ('confirmed_valid', 'needs_reversal')),
  note          TEXT NULL CHECK (note IS NULL OR length(btrim(note)) BETWEEN 1 AND 500),
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (event_seq, anomaly_code),
  CHECK (updated_at >= created_at)
);

CREATE INDEX transaction_anomaly_confirmations_status_idx
  ON transaction_anomaly_confirmations (status, updated_at DESC);

CREATE FUNCTION validate_transaction_anomaly_confirmation() RETURNS trigger AS $$
DECLARE
  target_type event_type;
BEGIN
  IF TG_OP = 'UPDATE' AND NEW.created_at <> OLD.created_at THEN
    RAISE EXCEPTION 'transaction_anomaly_confirmations.created_at is immutable';
  END IF;

  SELECT type INTO target_type FROM events WHERE seq = NEW.event_seq;
  IF target_type IS NULL THEN
    RAISE EXCEPTION 'event % does not exist', NEW.event_seq;
  END IF;
  IF target_type = 'REVERSAL' THEN
    RAISE EXCEPTION 'reversal event % cannot be confirmed as an anomaly', NEW.event_seq;
  END IF;
  IF EXISTS (SELECT 1 FROM events WHERE reverses_seq = NEW.event_seq) THEN
    RAISE EXCEPTION 'reversed event % cannot be confirmed as an anomaly', NEW.event_seq;
  END IF;

  RETURN NEW;
END; $$ LANGUAGE plpgsql;

CREATE TRIGGER transaction_anomaly_confirmations_validate
  BEFORE INSERT OR UPDATE ON transaction_anomaly_confirmations
  FOR EACH ROW EXECUTE FUNCTION validate_transaction_anomaly_confirmation();
