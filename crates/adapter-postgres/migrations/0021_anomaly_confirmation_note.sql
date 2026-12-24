ALTER TABLE transaction_anomaly_confirmations
  DROP CONSTRAINT transaction_anomaly_confirmations_note_check;

ALTER TABLE transaction_anomaly_confirmations
  ADD CONSTRAINT transaction_anomaly_confirmations_note_check CHECK (
    note IS NULL OR (
      length(note) <= 500
      AND btrim(note, E' \t\r\n') <> ''
      AND note !~ '[[:cntrl:]]'
    )
  );
