
\timing on

BEGIN;

SET LOCAL lock_timeout = '3s';

CREATE TABLE public.malla_world_node_hourly (
    hour_id DOUBLE PRECISION NOT NULL,
    node_id BIGINT NOT NULL,
    packet_count BIGINT NOT NULL,
    rssi_sum DOUBLE PRECISION,
    rssi_count BIGINT NOT NULL,
    snr_sum DOUBLE PRECISION,
    snr_count BIGINT NOT NULL,
    last_seen DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (hour_id, node_id)
);

CREATE TABLE public.malla_world_node_hourly_ready (
    hour_id DOUBLE PRECISION PRIMARY KEY
);

CREATE SEQUENCE public.malla_world_node_hourly_revision;

CREATE TABLE public.malla_world_node_hourly_dirty (
    hour_id DOUBLE PRECISION PRIMARY KEY,
    revision BIGINT NOT NULL DEFAULT
        nextval('public.malla_world_node_hourly_revision')
);

CREATE FUNCTION public.malla_world_queue_node_hourly()
RETURNS trigger
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    current_hour BIGINT;
    cutoff DOUBLE PRECISION;
BEGIN
    current_hour := FLOOR(
        EXTRACT(EPOCH FROM clock_timestamp()) / 3600
    );

    cutoff := (current_hour - 192) * 3600;

    IF TG_OP = 'INSERT' THEN

        INSERT INTO public.malla_world_node_hourly_dirty (hour_id)
        SELECT DISTINCT FLOOR(timestamp / 3600)
        FROM new_packets
        WHERE from_node_id IS NOT NULL
          AND timestamp >= cutoff
          AND timestamp < 'Infinity'::double precision
        ORDER BY 1
        ON CONFLICT (hour_id) DO UPDATE
        SET revision = EXCLUDED.revision;

    ELSIF TG_OP = 'DELETE' THEN

        INSERT INTO public.malla_world_node_hourly_dirty (hour_id)
        SELECT DISTINCT FLOOR(timestamp / 3600)
        FROM old_packets
        WHERE from_node_id IS NOT NULL
          AND timestamp >= cutoff
          AND timestamp < 'Infinity'::double precision
        ORDER BY 1
        ON CONFLICT (hour_id) DO UPDATE
        SET revision = EXCLUDED.revision;

    ELSIF TG_OP = 'UPDATE' THEN

        INSERT INTO public.malla_world_node_hourly_dirty (hour_id)
        SELECT FLOOR(timestamp / 3600)
        FROM old_packets
        WHERE from_node_id IS NOT NULL
          AND timestamp >= cutoff
          AND timestamp < 'Infinity'::double precision

        UNION

        SELECT FLOOR(timestamp / 3600)
        FROM new_packets
        WHERE from_node_id IS NOT NULL
          AND timestamp >= cutoff
          AND timestamp < 'Infinity'::double precision
        ORDER BY 1
        ON CONFLICT (hour_id) DO UPDATE
        SET revision = EXCLUDED.revision;

    ELSIF TG_OP = 'TRUNCATE' THEN

        INSERT INTO public.malla_world_node_hourly_dirty (hour_id)
        SELECT generate_series(current_hour - 192, current_hour)
        ORDER BY 1
        ON CONFLICT (hour_id) DO UPDATE
        SET revision = EXCLUDED.revision;

    END IF;

    RETURN NULL;
END;
$$;

CREATE TRIGGER malla_world_node_hourly_insert
AFTER INSERT ON public.packet_history
REFERENCING NEW TABLE AS new_packets
FOR EACH STATEMENT
EXECUTE FUNCTION public.malla_world_queue_node_hourly();

CREATE TRIGGER malla_world_node_hourly_delete
AFTER DELETE ON public.packet_history
REFERENCING OLD TABLE AS old_packets
FOR EACH STATEMENT
EXECUTE FUNCTION public.malla_world_queue_node_hourly();

CREATE TRIGGER malla_world_node_hourly_update
AFTER UPDATE ON public.packet_history
REFERENCING OLD TABLE AS old_packets
NEW TABLE AS new_packets
FOR EACH STATEMENT
EXECUTE FUNCTION public.malla_world_queue_node_hourly();

CREATE TRIGGER malla_world_node_hourly_truncate
AFTER TRUNCATE ON public.packet_history
FOR EACH STATEMENT
EXECUTE FUNCTION public.malla_world_queue_node_hourly();

COMMIT;
