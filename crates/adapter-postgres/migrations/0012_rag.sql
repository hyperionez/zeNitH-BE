CREATE EXTENSION IF NOT EXISTS pg_search;

CREATE TABLE rag_index_state (
  singleton  BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
  version    BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO rag_index_state (singleton) VALUES (TRUE);

CREATE TABLE rag_documents (
  doc_id             UUID PRIMARY KEY,
  source_path        TEXT NOT NULL UNIQUE CHECK (length(btrim(source_path)) BETWEEN 1 AND 512),
  title              TEXT NOT NULL CHECK (length(btrim(title)) BETWEEN 1 AND 300),
  doc_type           TEXT NOT NULL CHECK (doc_type IN (
                       'thesis', 'journal', 'philosophy', 'research', 'ai_analysis'
                     )),
  asset              TEXT CHECK (asset IS NULL OR length(btrim(asset)) BETWEEN 1 AND 32),
  written_at         TIMESTAMPTZ NOT NULL,
  content_hash       BYTEA NOT NULL CHECK (length(content_hash) = 32),
  pipeline_signature BYTEA NOT NULL CHECK (length(pipeline_signature) = 32),
  chunk_count        INT NOT NULL CHECK (chunk_count >= 0),
  index_version      BIGINT NOT NULL CHECK (index_version >= 1),
  indexed_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX rag_documents_filter_idx ON rag_documents (doc_type, asset, written_at);

CREATE TABLE rag_chunks (
  chunk_id       UUID PRIMARY KEY,
  doc_id         UUID NOT NULL REFERENCES rag_documents(doc_id) ON DELETE CASCADE,
  ord            INT NOT NULL CHECK (ord >= 0),
  section        TEXT NOT NULL DEFAULT '' CHECK (length(section) <= 500),
  content        TEXT NOT NULL CHECK (length(btrim(content)) BETWEEN 1 AND 8000),
  context_prefix TEXT CHECK (context_prefix IS NULL OR length(btrim(context_prefix)) BETWEEN 1 AND 1000),
  embedding      vector(1024) NOT NULL,
  UNIQUE (doc_id, ord)
);

CREATE INDEX rag_chunks_embedding_hnsw ON rag_chunks USING hnsw (embedding vector_cosine_ops);

CREATE INDEX rag_chunks_bm25 ON rag_chunks
  USING bm25 (chunk_id, section, content, context_prefix);
