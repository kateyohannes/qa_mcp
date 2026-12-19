-- Dedicated to the platform QA observer. Runs once on an empty development volume.
SELECT pg_create_logical_replication_slot('qa_mcp_platform', 'wal2json');
