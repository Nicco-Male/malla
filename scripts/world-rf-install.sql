\timing on

BEGIN;

SET LOCAL lock_timeout = '3s';

CREATE TABLE public.malla_world_rf_daily (
    day_id DOUBLE PRECISION NOT NULL,
    from_node_id BIGINT NOT NULL,
    gateway_id TEXT NOT NULL,
    packet_count BIGINT NOT NULL,
    rssi_sum DOUBLE PRECISION,
    rssi_count BIGINT NOT NULL,
    snr_sum DOUBLE PRECISION,
    snr_count BIGINT NOT NULL,
    last_seen DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (day_id, from_node_id, gateway_id)
);

CREATE SEQUENCE public.malla_world_rf_revision;

CREATE TABLE public.malla_world_rf_dirty (
    day_id DOUBLE PRECISION PRIMARY KEY,
    revision BIGINT NOT NULL DEFAULT
        nextval('public.malla_world_rf_revision')
);

CREATE FUNCTION public.malla_world_queue_rf()
RETURNS trigger
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN

        INSERT INTO public.malla_world_rf_dirty (day_id)
        SELECT DISTINCT FLOOR(timestamp / 86400)
        FROM new_packets
        WHERE from_node_id IS NOT NULL
          AND gateway_id IS NOT NULL
          AND hop_start = hop_limit
        ORDER BY 1
        ON CONFLICT (day_id) DO UPDATE
        SET revision = EXCLUDED.revision;

    ELSIF TG_OP = 'DELETE' THEN

        INSERT INTO public.malla_world_rf_dirty (day_id)
        SELECT DISTINCT FLOOR(timestamp / 86400)
        FROM old_packets
        WHERE from_node_id IS NOT NULL
          AND gateway_id IS NOT NULL
          AND hop_start = hop_limit
        ORDER BY 1
        ON CONFLICT (day_id) DO UPDATE
        SET revision = EXCLUDED.revision;

    ELSIF TG_OP = 'UPDATE' THEN

        INSERT INTO public.malla_world_rf_dirty (day_id)
        SELECT FLOOR(timestamp / 86400)
        FROM old_packets
        WHERE from_node_id IS NOT NULL
          AND gateway_id IS NOT NULL
          AND hop_start = hop_limit

        UNION

        SELECT FLOOR(timestamp / 86400)
        FROM new_packets
        WHERE from_node_id IS NOT NULL
          AND gateway_id IS NOT NULL
          AND hop_start = hop_limit
        ORDER BY 1
        ON CONFLICT (day_id) DO UPDATE
        SET revision = EXCLUDED.revision;

    ELSIF TG_OP = 'TRUNCATE' THEN

        INSERT INTO public.malla_world_rf_dirty (day_id)
        SELECT DISTINCT day_id
        FROM public.malla_world_rf_daily
        ORDER BY 1
        ON CONFLICT (day_id) DO UPDATE
        SET revision = EXCLUDED.revision;

    END IF;

    RETURN NULL;
END;
$$;

CREATE TRIGGER malla_world_rf_insert
AFTER INSERT ON public.packet_history
REFERENCING NEW TABLE AS new_packets
FOR EACH STATEMENT
EXECUTE FUNCTION public.malla_world_queue_rf();

CREATE TRIGGER malla_world_rf_delete
AFTER DELETE ON public.packet_history
REFERENCING OLD TABLE AS old_packets
FOR EACH STATEMENT
EXECUTE FUNCTION public.malla_world_queue_rf();

CREATE TRIGGER malla_world_rf_update
AFTER UPDATE ON public.packet_history
REFERENCING OLD TABLE AS old_packets
NEW TABLE AS new_packets
FOR EACH STATEMENT
EXECUTE FUNCTION public.malla_world_queue_rf();

CREATE TRIGGER malla_world_rf_truncate
AFTER TRUNCATE ON public.packet_history
FOR EACH STATEMENT
EXECUTE FUNCTION public.malla_world_queue_rf();

COMMIT;
