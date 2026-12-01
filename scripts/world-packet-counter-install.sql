BEGIN;

SET LOCAL lock_timeout = '3s';

CREATE TABLE public.malla_world_packet_counter (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    base_count BIGINT,
    delta_count BIGINT NOT NULL DEFAULT 0
);

INSERT INTO public.malla_world_packet_counter
    (singleton, base_count, delta_count)
VALUES (TRUE, NULL, 0);

CREATE FUNCTION public.malla_world_update_packet_counter()
RETURNS trigger
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        UPDATE public.malla_world_packet_counter
        SET delta_count = delta_count +
            (SELECT COUNT(*) FROM inserted_packets)
        WHERE singleton;

    ELSIF TG_OP = 'DELETE' THEN
        UPDATE public.malla_world_packet_counter
        SET delta_count = delta_count -
            (SELECT COUNT(*) FROM deleted_packets)
        WHERE singleton;

    ELSIF TG_OP = 'TRUNCATE' THEN
        UPDATE public.malla_world_packet_counter
        SET base_count = 0, delta_count = 0
        WHERE singleton;
    END IF;

    RETURN NULL;
END;
$$;

CREATE TRIGGER malla_world_count_insert
AFTER INSERT ON public.packet_history
REFERENCING NEW TABLE AS inserted_packets
FOR EACH STATEMENT
EXECUTE FUNCTION public.malla_world_update_packet_counter();

CREATE TRIGGER malla_world_count_delete
AFTER DELETE ON public.packet_history
REFERENCING OLD TABLE AS deleted_packets
FOR EACH STATEMENT
EXECUTE FUNCTION public.malla_world_update_packet_counter();

CREATE TRIGGER malla_world_count_truncate
AFTER TRUNCATE ON public.packet_history
FOR EACH STATEMENT
EXECUTE FUNCTION public.malla_world_update_packet_counter();

COMMIT;
