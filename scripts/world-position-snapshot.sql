\timing on

BEGIN;

SET LOCAL lock_timeout = '3s';
SET LOCAL statement_timeout = '300s';
SET LOCAL work_mem = '32MB';

CREATE MATERIALIZED VIEW public.malla_world_latest_positions AS
SELECT
    packet_id,
    node_id,
    portnum,
    timestamp,
    raw_payload,
    row_num
FROM (
    SELECT
        id AS packet_id,
        from_node_id AS node_id,
        portnum,
        timestamp,
        raw_payload,
        ROW_NUMBER() OVER (
            PARTITION BY from_node_id
            ORDER BY timestamp DESC, id DESC
        ) AS row_num
    FROM public.packet_history
    WHERE portnum IN (3, 73)
    AND raw_payload IS NOT NULL
    AND from_node_id IS NOT NULL
) ranked
WHERE row_num <= 5;

CREATE UNIQUE INDEX idx_world_latest_positions_id
ON public.malla_world_latest_positions (packet_id);

CREATE INDEX idx_world_latest_positions_node
ON public.malla_world_latest_positions
(node_id, timestamp DESC);

COMMIT;

ANALYZE public.malla_world_latest_positions;
