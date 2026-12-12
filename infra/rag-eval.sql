\set ON_ERROR_STOP on
\if :{?eval_role}
\else
\set eval_role ledger_eval_owner
\endif
\if :{?eval_prefix_database}
\else
\set eval_prefix_database rag_eval_prefix
\endif
\if :{?eval_plain_database}
\else
\set eval_plain_database rag_eval_plain
\endif
CREATE ROLE :"eval_role" LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE;
\password :"eval_role"
CREATE DATABASE :"eval_prefix_database" OWNER :"eval_role";
REVOKE CONNECT, TEMPORARY ON DATABASE :"eval_prefix_database" FROM PUBLIC;
CREATE DATABASE :"eval_plain_database" OWNER :"eval_role";
REVOKE CONNECT, TEMPORARY ON DATABASE :"eval_plain_database" FROM PUBLIC;
\connect :"eval_prefix_database"
CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS pg_search;
\connect :"eval_plain_database"
CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS pg_search;
