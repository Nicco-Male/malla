\timing on

BEGIN;

SET LOCAL statement_timeout = '120s';
SET LOCAL lock_timeout = '3s';
SET LOCAL work_mem = '32MB';

INSERT INTO public.malla_world_rf_daily
SELECT
    FLOOR(timestamp / 86400),
    from_node_id,
    gateway_id,
    COUNT(*),
    SUM(rssi::double precision),
    COUNT(rssi),
    SUM(snr::double precision),
    COUNT(snr),
    MAX(timestamp)
FROM public.packet_history
WHERE from_node_id IS NOT NULL
  AND gateway_id IS NOT NULL
  AND hop_start = hop_limit
GROUP BY 1, 2, 3;

COMMIT;

ANALYZE public.malla_world_rf_daily;
