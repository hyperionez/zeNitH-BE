\set ON_ERROR_STOP on
\if :{?runtime_role}
\else
\set runtime_role ledger_runtime
\endif
CREATE ROLE :"runtime_role" LOGIN PASSWORD :'runtime_password';
