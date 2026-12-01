
\timing on

BEGIN ISOLATION LEVEL REPEATABLE READ;

SET LOCAL statement_timeout = '180s';
SET LOCAL lock_timeout = '3s';
SET LOCAL work_mem = '32MB';

SELECT FLOOR(
    EXTRACT(EPOCH FROM NOW()) / 3600
)::bigint AS current_hour
\gset

INSERT INTO public.malla_world_node_hourly
SELECT
    FLOOR(timestamp / 3600),
    from_node_id,
    COUNT(*),
    SUM(rssi::double precision),
    COUNT(rssi),
    SUM(snr::double precision),
    COUNT(snr),
    MAX(timestamp)
FROM public.packet_history
WHERE from_node_id IS NOT NULL
  AND timestamp >= (:current_hour - 192) * 3600
  AND timestamp < :current_hour * 3600
GROUP BY 1, 2;

INSERT INTO public.malla_world_node_hourly_ready
SELECT generate_series(
    :current_hour - 192,
    :current_hour - 1
);

COMMIT;

ANALYZE public.malla_world_node_hourly;
ANALYZE public.malla_world_node_hourly_ready;
