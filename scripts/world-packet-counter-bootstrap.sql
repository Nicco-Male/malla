\timing on

SET statement_timeout = '180s';

SELECT COUNT(*) - (
    SELECT delta_count
    FROM public.malla_world_packet_counter
    WHERE singleton
) AS initial_baseline
FROM public.packet_history
\gset

UPDATE public.malla_world_packet_counter
SET base_count = :initial_baseline
WHERE singleton
AND base_count IS NULL;

SELECT
    base_count,
    delta_count,
    base_count + delta_count AS total_packets
FROM public.malla_world_packet_counter
WHERE singleton;

SELECT
    c.base_count + c.delta_count AS incremental_count,
    p.actual_count,
    c.base_count + c.delta_count = p.actual_count AS matches
FROM public.malla_world_packet_counter c
CROSS JOIN (
    SELECT COUNT(*) AS actual_count
    FROM public.packet_history
) p
WHERE c.singleton;
