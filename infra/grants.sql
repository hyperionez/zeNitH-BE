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
GRANT SELECT, INSERT, UPDATE (category, fetched_at, attempted_at) ON TABLE asset_categories TO :"runtime_role";
