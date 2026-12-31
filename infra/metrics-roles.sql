\set ON_ERROR_STOP on
\if :{?metrics_role}
\else
\set metrics_role ledger_metrics
\endif
CREATE ROLE :"metrics_role" LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT PASSWORD :'metrics_password';
