\set ON_ERROR_STOP on
\if :{?ml_role}
\else
\set ml_role ledger_ml
\endif
CREATE ROLE :"ml_role" LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT PASSWORD :'ml_password';
