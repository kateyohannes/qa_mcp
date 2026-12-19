-- Provision only on initialization of a fresh, disposable shop cluster.
SELECT pg_create_logical_replication_slot('qa_mcp_local', 'wal2json');
SELECT pg_create_logical_replication_slot('qa_mcp_perf', 'wal2json');
SELECT pg_create_logical_replication_slot('qa_mcp_integration', 'wal2json');
