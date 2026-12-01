\timing on

BEGIN;

SET LOCAL lock_timeout = '3s';

CREATE TABLE public.malla_world_position_queue (
    node_id BIGINT PRIMARY KEY,
    queued_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE public.malla_world_position_cache (
    packet_id BIGINT PRIMARY KEY,
    node_id BIGINT NOT NULL,
    portnum INTEGER NOT NULL,
    timestamp DOUBLE PRECISION NOT NULL,
    raw_payload BYTEA NOT NULL,
    row_num BIGINT NOT NULL
);

CREATE INDEX idx_world_position_cache_node
ON public.malla_world_position_cache
(node_id, timestamp DESC);

CREATE FUNCTION public.malla_world_queue_position()
RETURNS trigger
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN

        INSERT INTO public.malla_world_position_queue (node_id)
        SELECT DISTINCT from_node_id
        FROM new_packets
        WHERE portnum IN (3, 73)
          AND from_node_id IS NOT NULL
          AND raw_payload IS NOT NULL
        ORDER BY from_node_id
        ON CONFLICT (node_id) DO UPDATE
        SET queued_at = clock_timestamp();

    ELSIF TG_OP = 'DELETE' THEN

        INSERT INTO public.malla_world_position_queue (node_id)
        SELECT DISTINCT from_node_id
        FROM old_packets
        WHERE portnum IN (3, 73)
          AND from_node_id IS NOT NULL
          AND raw_payload IS NOT NULL
        ORDER BY from_node_id
        ON CONFLICT (node_id) DO UPDATE
        SET queued_at = clock_timestamp();

    ELSIF TG_OP = 'UPDATE' THEN

        INSERT INTO public.malla_world_position_queue (node_id)
        SELECT from_node_id
        FROM (
            SELECT from_node_id
            FROM old_packets
            WHERE portnum IN (3, 73)
              AND from_node_id IS NOT NULL
              AND raw_payload IS NOT NULL

            UNION

            SELECT from_node_id
            FROM new_packets
            WHERE portnum IN (3, 73)
              AND from_node_id IS NOT NULL
              AND raw_payload IS NOT NULL
        ) changed
        ORDER BY from_node_id
        ON CONFLICT (node_id) DO UPDATE
        SET queued_at = clock_timestamp();

    END IF;

    RETURN NULL;
END;
$$;

CREATE TRIGGER malla_world_position_insert
AFTER INSERT ON public.packet_history
REFERENCING NEW TABLE AS new_packets
FOR EACH STATEMENT
EXECUTE FUNCTION public.malla_world_queue_position();

CREATE TRIGGER malla_world_position_delete
AFTER DELETE ON public.packet_history
REFERENCING OLD TABLE AS old_packets
FOR EACH STATEMENT
EXECUTE FUNCTION public.malla_world_queue_position();

CREATE TRIGGER malla_world_position_update
AFTER UPDATE ON public.packet_history
REFERENCING OLD TABLE AS old_packets
NEW TABLE AS new_packets
FOR EACH STATEMENT
EXECUTE FUNCTION public.malla_world_queue_position();

CREATE FUNCTION public.malla_world_refresh_positions(
    batch_size INTEGER DEFAULT 500
)
RETURNS INTEGER
LANGUAGE plpgsql
AS $$
DECLARE
    ids BIGINT[];
BEGIN
    SELECT array_agg(node_id)
    INTO ids
    FROM (
        SELECT node_id
        FROM public.malla_world_position_queue
        ORDER BY node_id
        LIMIT greatest(1, least(batch_size, 2000))
        FOR UPDATE SKIP LOCKED
    ) pending;

    IF ids IS NULL THEN
        RETURN 0;
    END IF;

    DELETE FROM public.malla_world_position_cache
    WHERE node_id = ANY(ids);

    INSERT INTO public.malla_world_position_cache (
        packet_id, node_id, portnum,
        timestamp, raw_payload, row_num
    )
    SELECT
        p.id,
        n.node_id,
        p.portnum,
        p.timestamp,
        p.raw_payload,
        ROW_NUMBER() OVER (
            PARTITION BY n.node_id
            ORDER BY p.timestamp DESC, p.id DESC
        )
    FROM unnest(ids) AS n(node_id)
    CROSS JOIN LATERAL (
        SELECT id, portnum, timestamp, raw_payload
        FROM public.packet_history
        WHERE from_node_id = n.node_id
          AND portnum IN (3, 73)
          AND raw_payload IS NOT NULL
        ORDER BY timestamp DESC, id DESC
        LIMIT 5
    ) p;

    DELETE FROM public.malla_world_position_queue
    WHERE node_id = ANY(ids);

    RETURN cardinality(ids);
END;
$$;

COMMIT;
