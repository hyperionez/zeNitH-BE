ALTER TABLE prices_1h
  DROP CONSTRAINT prices_1h_asset_check,
  ADD CONSTRAINT prices_1h_asset_check
    CHECK (octet_length(asset) BETWEEN 1 AND 20
           AND asset COLLATE pg_c_utf8 ~ '^[0-9[:alpha:]]+$'
           AND asset COLLATE pg_c_utf8 !~ '[[:lower:]]'
           AND asset !~ '[ᅟᅠㅤﾠ]'
           AND (asset COLLATE "C" !~ '[A-Za-z]' OR asset COLLATE "C" ~ '^[A-Z0-9]+$'));

ALTER TABLE asset_categories
  DROP CONSTRAINT asset_categories_asset_check,
  ADD CONSTRAINT asset_categories_asset_check
    CHECK (octet_length(asset) BETWEEN 1 AND 20
           AND asset COLLATE pg_c_utf8 ~ '^[0-9[:alpha:]]+$'
           AND asset COLLATE pg_c_utf8 !~ '[[:lower:]]'
           AND asset !~ '[ᅟᅠㅤﾠ]'
           AND (asset COLLATE "C" !~ '[A-Za-z]' OR asset COLLATE "C" ~ '^[A-Z0-9]+$'));

ALTER TABLE settings
  DROP CONSTRAINT settings_benchmark_asset_check,
  ADD CONSTRAINT settings_benchmark_asset_check
    CHECK (octet_length(benchmark_asset) BETWEEN 1 AND 20
           AND benchmark_asset COLLATE pg_c_utf8 ~ '^[0-9[:alpha:]]+$'
           AND benchmark_asset COLLATE pg_c_utf8 !~ '[[:lower:]]'
           AND benchmark_asset !~ '[ᅟᅠㅤﾠ]'
           AND (benchmark_asset COLLATE "C" !~ '[A-Za-z]'
                OR benchmark_asset COLLATE "C" ~ '^[A-Z0-9]+$')
           AND benchmark_asset <> 'USDT');
