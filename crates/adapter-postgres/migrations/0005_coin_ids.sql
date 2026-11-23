ALTER TABLE settings
  ADD COLUMN coin_ids JSONB NOT NULL DEFAULT '{}'::jsonb
             CHECK (jsonb_typeof(coin_ids) = 'object'
                    AND pg_column_size(coin_ids) < 16384);
