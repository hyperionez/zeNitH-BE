\set ON_ERROR_STOP on
\if :{?ml_role}
\else
\set ml_role ledger_ml
\endif
GRANT CONNECT ON DATABASE :"DBNAME" TO :"ml_role";
GRANT USAGE ON SCHEMA public TO :"ml_role";
GRANT SELECT, UPDATE ON TABLE rag_index_state TO :"ml_role";
GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE rag_documents TO :"ml_role";
GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE rag_chunks TO :"ml_role";
GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE rag_query_cache TO :"ml_role";
GRANT SELECT, INSERT, DELETE ON TABLE rag_traces TO :"ml_role";
