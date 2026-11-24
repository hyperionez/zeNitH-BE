CREATE TABLE asset_categories (
  asset         TEXT PRIMARY KEY CHECK (asset ~ '^[A-Z0-9]{1,20}$'),
  category      TEXT CHECK (category IN ('stablecoin', 'rwa', 'meme', 'layer2', 'layer1',
                                         'ai', 'gaming', 'exchange', 'defi', 'other')),
  fetched_at    TIMESTAMPTZ,
  attempted_at  TIMESTAMPTZ NOT NULL,
  CONSTRAINT asset_categories_fetched_with_category
    CHECK ((category IS NULL) = (fetched_at IS NULL))
);
