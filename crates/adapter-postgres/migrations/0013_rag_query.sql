CREATE TABLE rag_query_cache (
  cache_key     BYTEA PRIMARY KEY CHECK (length(cache_key) = 32),
  index_version BIGINT NOT NULL CHECK (index_version >= 0),
  result        JSONB NOT NULL CHECK (jsonb_typeof(result) = 'object'),
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  last_hit_at   TIMESTAMPTZ,
  hit_count     INT NOT NULL DEFAULT 0 CHECK (hit_count >= 0)
);

CREATE INDEX rag_query_cache_version_idx ON rag_query_cache (index_version);

CREATE TABLE rag_traces (
  trace_id      UUID PRIMARY KEY,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  cache_key     BYTEA NOT NULL CHECK (length(cache_key) = 32),
  index_version BIGINT NOT NULL CHECK (index_version >= 0),
  status        TEXT NOT NULL CHECK (status IN ('ok', 'insufficient', 'error')),
  cached        BOOLEAN NOT NULL,
  attempts      SMALLINT NOT NULL CHECK (attempts BETWEEN 0 AND 3),
  rewrite_mode  TEXT NOT NULL CHECK (rewrite_mode IN ('llm', 'relaxed', 'none')),
  chunk_count   SMALLINT NOT NULL CHECK (chunk_count BETWEEN 0 AND 50),
  top_score     REAL CHECK (top_score IS NULL OR top_score BETWEEN 0 AND 1),
  total_ms      INT NOT NULL CHECK (total_ms >= 0),
  stages        JSONB NOT NULL CHECK (jsonb_typeof(stages) = 'array')
);

CREATE INDEX rag_traces_created_idx ON rag_traces (created_at);
