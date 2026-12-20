\set ON_ERROR_STOP on
\if :{?runtime_role}
\else
\set runtime_role ledger_runtime
\endif
REVOKE CONNECT, TEMPORARY ON DATABASE :"DBNAME" FROM PUBLIC;
GRANT CONNECT ON DATABASE :"DBNAME" TO :"runtime_role";
GRANT USAGE ON SCHEMA public TO :"runtime_role";
GRANT SELECT ON TABLE _sqlx_migrations TO :"runtime_role";
GRANT SELECT, INSERT ON TABLE events TO :"runtime_role";
GRANT SELECT, INSERT ON TABLE prices_1h TO :"runtime_role";
GRANT SELECT, INSERT, UPDATE ON TABLE settings TO :"runtime_role";
GRANT SELECT, INSERT, UPDATE (category, source, fetched_at, attempted_at) ON TABLE asset_categories TO :"runtime_role";
GRANT SELECT, INSERT, UPDATE (draft, warnings, status, resulting_seq, decided_at, updated_at) ON TABLE proposals TO :"runtime_role";
GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE llm_cache TO :"runtime_role";
GRANT SELECT, INSERT ON TABLE llm_calls TO :"runtime_role";
GRANT SELECT, INSERT ON TABLE exchange_fills TO :"runtime_role";
GRANT SELECT, INSERT, UPDATE ON TABLE exchange_sync_cursors TO :"runtime_role";
GRANT SELECT, INSERT ON TABLE exchange_balance_snapshots TO :"runtime_role";
GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE reconciliation_resolutions TO :"runtime_role";
GRANT SELECT ON TABLE rag_index_state TO :"runtime_role";
GRANT SELECT, INSERT, UPDATE ON TABLE anchor_settings TO :"runtime_role";
GRANT SELECT, INSERT, UPDATE (from_seq, to_seq, merkle_root, head_hash, tx_hash, block_number, block_time, status, error, created_at) ON TABLE anchors TO :"runtime_role";
GRANT SELECT, INSERT ON TABLE anchor_prices TO :"runtime_role";
