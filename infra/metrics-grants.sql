\set ON_ERROR_STOP on
\if :{?metrics_role}
\else
\set metrics_role ledger_metrics
\endif
GRANT CONNECT ON DATABASE :"DBNAME" TO :"metrics_role";
GRANT USAGE ON SCHEMA public TO :"metrics_role";
GRANT SELECT ON TABLE anchors TO :"metrics_role";
GRANT SELECT ON TABLE metrics_stream_heads TO :"metrics_role";
