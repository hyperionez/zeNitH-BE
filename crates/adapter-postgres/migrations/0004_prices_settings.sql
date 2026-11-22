CREATE TABLE prices_1h (
  asset       TEXT NOT NULL CHECK (asset ~ '^[A-Z0-9]{1,20}$'),
  hour_start  TIMESTAMPTZ NOT NULL CHECK (extract(epoch FROM hour_start) % 3600 = 0),
  close       NUMERIC(28,18) NOT NULL CHECK (close > 0 AND close <> 'NaN'),
  source      TEXT NOT NULL CHECK (source ~ '^[a-z0-9_-]{1,32}$'),
  PRIMARY KEY (asset, hour_start)
);

CREATE TABLE settings (
  singleton              BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
  risk_free_rate         NUMERIC(12,8) NOT NULL DEFAULT 0 CHECK (risk_free_rate BETWEEN -1 AND 1),
  benchmark_asset        TEXT NOT NULL DEFAULT 'BTC'
                         CHECK (benchmark_asset ~ '^[A-Z0-9]{1,20}$' AND benchmark_asset <> 'USDT'),
  target_allocation      JSONB NOT NULL DEFAULT '{}'::jsonb
                         CHECK (jsonb_typeof(target_allocation) = 'object'
                                AND pg_column_size(target_allocation) < 16384),
  backup_target          TEXT CHECK (length(backup_target) BETWEEN 1 AND 1024
                                     AND btrim(backup_target) <> ''),
  backup_interval_hours  INTEGER CHECK (backup_interval_hours BETWEEN 1 AND 8760),
  updated_at             TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO settings DEFAULT VALUES;
