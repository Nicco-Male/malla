\timing on

BEGIN;

SET LOCAL statement_timeout = '300s';
SET LOCAL work_mem = '32MB';

INSERT INTO public.malla_world_position_cache
SELECT
    packet_id, node_id, portnum,
    timestamp, raw_payload, row_num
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

COMMIT;

ANALYZE public.malla_world_position_cache;
