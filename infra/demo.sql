\set ON_ERROR_STOP on
\if :{?demo_role}
\else
\set demo_role ledger_demo_owner
\endif
\if :{?demo_database}
\else
\set demo_database ledger_demo
\endif
CREATE ROLE :"demo_role" LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE;
\password :"demo_role"
CREATE DATABASE :"demo_database" OWNER :"demo_role";
REVOKE CONNECT, TEMPORARY ON DATABASE :"demo_database" FROM PUBLIC;
\connect :"demo_database"
CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS pg_search;
