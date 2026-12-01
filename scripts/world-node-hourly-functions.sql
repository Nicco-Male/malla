
\timing on

BEGIN;

SET LOCAL lock_timeout = '3s';

CREATE FUNCTION public.malla_world_refresh_node_hourly()
RETURNS INTEGER
LANGUAGE plpgsql
AS $$
DECLARE
    current_hour BIGINT;
    selected_hour DOUBLE PRECISION;
    selected_revision BIGINT;
BEGIN
    IF NOT pg_try_advisory_xact_lock(73601203) THEN
        RETURN 0;
    END IF;

    current_hour := FLOOR(
        EXTRACT(EPOCH FROM clock_timestamp()) / 3600
    );

    SELECT h.hour_id, d.revision
    INTO selected_hour, selected_revision
    FROM generate_series(
        current_hour - 192,
        current_hour - 1
    ) AS h(hour_id)
    LEFT JOIN public.malla_world_node_hourly_ready r
        ON r.hour_id = h.hour_id
    LEFT JOIN public.malla_world_node_hourly_dirty d
        ON d.hour_id = h.hour_id
    WHERE r.hour_id IS NULL
       OR d.hour_id IS NOT NULL
    ORDER BY h.hour_id
    LIMIT 1;

    IF NOT FOUND THEN
        RETURN 0;
    END IF;

    DELETE FROM public.malla_world_node_hourly
    WHERE hour_id = selected_hour;

    INSERT INTO public.malla_world_node_hourly
    SELECT
        selected_hour,
        from_node_id,
        COUNT(*),
        SUM(rssi::double precision),
        COUNT(rssi),
        SUM(snr::double precision),
        COUNT(snr),
        MAX(timestamp)
    FROM public.packet_history
    WHERE from_node_id IS NOT NULL
      AND timestamp >= selected_hour * 3600
      AND timestamp < (selected_hour + 1) * 3600
    GROUP BY from_node_id;

    INSERT INTO public.malla_world_node_hourly_ready (hour_id)
    VALUES (selected_hour)
    ON CONFLICT DO NOTHING;

    DELETE FROM public.malla_world_node_hourly_dirty
    WHERE hour_id = selected_hour
      AND revision = selected_revision;

    RETURN 1;
END;
$$;

CREATE OR REPLACE FUNCTION public.malla_world_get_top_nodes(
    p_since DOUBLE PRECISION
)
RETURNS TABLE (
    node_id BIGINT,
    packet_count BIGINT,
    avg_rssi DOUBLE PRECISION,
    avg_snr DOUBLE PRECISION,
    last_seen DOUBLE PRECISION
)
LANGUAGE plpgsql
STABLE
SET work_mem = '32MB'
SET jit = off
AS $$
DECLARE
    first_hour BIGINT;
    current_hour BIGINT;
BEGIN
    IF p_since IS NULL THEN
        RETURN;
    END IF;

    first_hour := FLOOR(p_since / 3600)::bigint + 1;

    current_hour := FLOOR(
        EXTRACT(EPOCH FROM statement_timestamp()) / 3600
    )::bigint;

    RETURN QUERY EXECUTE $query$

        WITH raw_hours AS MATERIALIZED (
            SELECT h.hour_id::double precision AS hour_id
            FROM generate_series($2, $3 - 1) h(hour_id)
            LEFT JOIN public.malla_world_node_hourly_ready r
                USING (hour_id)
            LEFT JOIN public.malla_world_node_hourly_dirty d
                USING (hour_id)
            WHERE r.hour_id IS NULL
               OR d.hour_id IS NOT NULL
        ),
        raw_ranges AS (
            SELECT
                hour_id * 3600 AS start_ts,
                (hour_id + 1) * 3600 AS end_ts
            FROM raw_hours

            UNION ALL

            SELECT
                $1::double precision,
                ($2 * 3600)::double precision
            WHERE $2 <= $3
        ),
        parts AS (
            SELECT
                a.node_id,
                a.packet_count,
                a.rssi_sum,
                a.rssi_count,
                a.snr_sum,
                a.snr_count,
                a.last_seen
            FROM public.malla_world_node_hourly a
            WHERE a.hour_id >= $2
              AND a.hour_id < $3
              AND NOT (
                  a.hour_id = ANY(
                      ARRAY(SELECT hour_id FROM raw_hours)
                  )
              )

            UNION ALL

            SELECT r.*
            FROM raw_ranges b
            CROSS JOIN LATERAL (
                SELECT
                    ph.from_node_id AS node_id,
                    COUNT(*) AS packet_count,
                    SUM(ph.rssi::double precision) AS rssi_sum,
                    COUNT(ph.rssi) AS rssi_count,
                    SUM(ph.snr::double precision) AS snr_sum,
                    COUNT(ph.snr) AS snr_count,
                    MAX(ph.timestamp) AS last_seen
                FROM public.packet_history ph
                WHERE ph.from_node_id IS NOT NULL
                  AND ph.timestamp >= b.start_ts
                  AND ph.timestamp < b.end_ts
                GROUP BY ph.from_node_id
            ) r

            UNION ALL

            SELECT
                from_node_id,
                COUNT(*),
                SUM(rssi::double precision),
                COUNT(rssi),
                SUM(snr::double precision),
                COUNT(snr),
                MAX(timestamp)
            FROM public.packet_history
            WHERE from_node_id IS NOT NULL
              AND timestamp >= GREATEST(
                  $1, ($3 * 3600)::double precision
              )
            GROUP BY from_node_id
        )
        SELECT
            p.node_id,
            SUM(p.packet_count)::bigint,
            SUM(p.rssi_sum) / NULLIF(SUM(p.rssi_count), 0),
            SUM(p.snr_sum) / NULLIF(SUM(p.snr_count), 0),
            MAX(p.last_seen)
        FROM parts p
        GROUP BY p.node_id
        ORDER BY SUM(p.packet_count) DESC, p.node_id
        LIMIT 10

    $query$ USING p_since, first_hour, current_hour;
END;
$$;

COMMIT;
