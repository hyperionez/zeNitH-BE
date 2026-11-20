CREATE FUNCTION require_next_event_seq() RETURNS trigger AS $$
DECLARE
  expected_seq BIGINT := COALESCE((SELECT max(seq) FROM events), 0) + 1;
BEGIN
  IF NEW.seq IS DISTINCT FROM expected_seq THEN
    RAISE EXCEPTION 'events.seq must be %, got %', expected_seq, NEW.seq;
  END IF;
  RETURN NEW;
END; $$ LANGUAGE plpgsql;

CREATE TRIGGER events_next_seq BEFORE INSERT ON events
  FOR EACH ROW EXECUTE FUNCTION require_next_event_seq();

ALTER TABLE events ADD CONSTRAINT events_reverses_earlier
  CHECK (reverses_seq IS NULL OR reverses_seq < seq);
