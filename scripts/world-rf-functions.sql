\timing on

BEGIN;

SET LOCAL lock_timeout = '3s';

CREATE FUNCTION public.malla_world_refresh_rf()
RETURNS INTEGER
LANGUAGE plpgsql
AS $$
DECLARE
    selected_day DOUBLE PRECISION;
    selected_revision BIGINT;
    removed INTEGER;
BEGIN
    IF NOT pg_try_advisory_xact_lock(73601202) THEN
        RETURN 0;
    END IF;

    SELECT d.day_id, d.revision
    INTO selected_day, selected_revision
    FROM public.malla_world_rf_dirty d
    WHERE d.day_id < FLOOR(
        EXTRACT(EPOCH FROM clock_timestamp()) / 86400
    )
    ORDER BY d.day_id
    LIMIT 1;

    IF NOT FOUND THEN
        RETURN 0;
    END IF;

    DELETE FROM public.malla_world_rf_daily
    WHERE day_id = selected_day;

    INSERT INTO public.malla_world_rf_daily
    SELECT
        selected_day,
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
      AND hop_start IS NOT NULL
      AND hop_limit IS NOT NULL
      AND hop_start = hop_limit
      AND timestamp >= selected_day * 86400
      AND timestamp < (selected_day + 1) * 86400
    GROUP BY from_node_id, gateway_id;

    DELETE FROM public.malla_world_rf_dirty
    WHERE day_id = selected_day
      AND revision = selected_revision;

    GET DIAGNOSTICS removed = ROW_COUNT;

    RETURN removed;
END;
$$;

CREATE FUNCTION public.malla_world_get_rf(
    p_start DOUBLE PRECISION DEFAULT NULL,
    p_end DOUBLE PRECISION DEFAULT NULL,
    p_gateway TEXT DEFAULT NULL
)
RETURNS TABLE (
    from_node_id BIGINT,
    gateway_id TEXT,
    packet_count BIGINT,
    avg_rssi DOUBLE PRECISION,
    avg_snr DOUBLE PRECISION,
    last_seen DOUBLE PRECISION
)
LANGUAGE sql
STABLE
AS $$
WITH raw_days AS MATERIALIZED (
    SELECT d.day_id
    FROM public.malla_world_rf_dirty d

    UNION

    SELECT FLOOR(p_start / 86400)
    WHERE p_start IS NOT NULL

    UNION

    SELECT FLOOR(p_end / 86400)
    WHERE p_end IS NOT NULL

    UNION

    SELECT FLOOR(
        EXTRACT(EPOCH FROM statement_timestamp()) / 86400
    )::double precision
),
parts AS (
    SELECT
        a.from_node_id,
        a.gateway_id,
        a.packet_count,
        a.rssi_sum,
        a.rssi_count,
        a.snr_sum,
        a.snr_count,
        a.last_seen
    FROM public.malla_world_rf_daily a
    WHERE NOT EXISTS (
        SELECT 1
        FROM raw_days d
        WHERE d.day_id = a.day_id
    )
    AND (
        p_start IS NULL
        OR a.day_id > FLOOR(p_start / 86400)
    )
    AND (
        p_end IS NULL
        OR a.day_id < FLOOR(p_end / 86400)
    )
    AND (
        p_gateway IS NULL
        OR a.gateway_id = p_gateway
    )

    UNION ALL

    SELECT
        r.from_node_id,
        r.gateway_id,
        r.packet_count,
        r.rssi_sum,
        r.rssi_count,
        r.snr_sum,
        r.snr_count,
        r.last_seen
    FROM raw_days d
    CROSS JOIN LATERAL (
        SELECT
            ph.from_node_id,
            ph.gateway_id,
            COUNT(*) AS packet_count,
            SUM(ph.rssi::double precision) AS rssi_sum,
            COUNT(ph.rssi) AS rssi_count,
            SUM(ph.snr::double precision) AS snr_sum,
            COUNT(ph.snr) AS snr_count,
            MAX(ph.timestamp) AS last_seen
        FROM public.packet_history ph
        WHERE ph.from_node_id IS NOT NULL
          AND ph.gateway_id IS NOT NULL
          AND ph.hop_start IS NOT NULL
          AND ph.hop_limit IS NOT NULL
          AND ph.hop_start = ph.hop_limit
          AND ph.timestamp >= d.day_id * 86400
          AND ph.timestamp < (d.day_id + 1) * 86400
          AND (p_start IS NULL OR ph.timestamp >= p_start)
          AND (p_end IS NULL OR ph.timestamp <= p_end)
          AND (p_gateway IS NULL OR ph.gateway_id = p_gateway)
        GROUP BY ph.from_node_id, ph.gateway_id
    ) r
    WHERE (
        p_start IS NULL
        OR d.day_id >= FLOOR(p_start / 86400)
    )
    AND (
        p_end IS NULL
        OR d.day_id <= FLOOR(p_end / 86400)
    )
)
SELECT
    p.from_node_id,
    p.gateway_id,
    SUM(p.packet_count)::bigint,
    SUM(p.rssi_sum) / NULLIF(SUM(p.rssi_count), 0),
    SUM(p.snr_sum) / NULLIF(SUM(p.snr_count), 0),
    MAX(p.last_seen)
FROM parts p
GROUP BY p.from_node_id, p.gateway_id;
$$;

COMMIT;
