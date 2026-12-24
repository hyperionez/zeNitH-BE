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
GRANT SELECT, INSERT ON TABLE price_history_1h TO :"ml_role";
GRANT SELECT, INSERT ON TABLE model_runs TO :"ml_role";
GRANT SELECT, INSERT ON TABLE forecasts TO :"ml_role";
GRANT SELECT ON TABLE forecast_assets TO :"ml_role";
GRANT SELECT, INSERT ON TABLE correlation_snapshots TO :"ml_role";
GRANT SELECT, INSERT ON TABLE regime_snapshots TO :"ml_role";
GRANT SELECT, INSERT ON TABLE market_anomalies TO :"ml_role";
