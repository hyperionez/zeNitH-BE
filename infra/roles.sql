\set ON_ERROR_STOP on
\if :{?runtime_role}
\else
\set runtime_role ledger_runtime
\endif
CREATE ROLE :"runtime_role" LOGIN PASSWORD :'runtime_password';
GRANT CONNECT ON DATABASE :"DBNAME" TO :"runtime_role";
GRANT USAGE ON SCHEMA public TO :"runtime_role";
GRANT SELECT, INSERT ON TABLE events TO :"runtime_role";
GRANT SELECT ON TABLE _sqlx_migrations TO :"runtime_role";
