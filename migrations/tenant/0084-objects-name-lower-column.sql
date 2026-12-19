CREATE OR REPLACE FUNCTION storage.set_object_name_lower()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    NEW.name_lower := lower(NEW.name);
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION storage.update_updated_at_column()
RETURNS trigger
LANGUAGE plpgsql
AS $function$
BEGIN
    IF current_setting('storage.preserve_updated_at', true) = 'true' THEN
        RETURN NEW;
    END IF;
    NEW.updated_at = now();
    RETURN NEW;
END;
$function$;

DO $$
DECLARE
    previous_lock_timeout text := current_setting('lock_timeout');
    deadline timestamptz := clock_timestamp() + CASE previous_lock_timeout
        WHEN '0' THEN interval '1 minute'
        ELSE previous_lock_timeout::interval
    END;
    has_column boolean;
    has_trigger boolean;
BEGIN
    SELECT EXISTS (
        SELECT 1
        FROM pg_catalog.pg_attribute
        WHERE attrelid = 'storage.objects'::regclass
          AND attname = 'name_lower'
          AND NOT attisdropped
    ) INTO has_column;

    SELECT EXISTS (
        SELECT 1
        FROM pg_catalog.pg_trigger
        WHERE tgrelid = 'storage.objects'::regclass
          AND tgname = 'set_objects_name_lower'
          AND NOT tgisinternal
    ) INTO has_trigger;

    IF has_column AND has_trigger THEN
        RETURN;
    END IF;

    LOOP
        PERFORM set_config(
            'lock_timeout',
            greatest(1, least(250, floor(extract(epoch FROM deadline - clock_timestamp()) * 1000)))::text || 'ms',
            true
        );

        BEGIN
            IF NOT has_column THEN
                ALTER TABLE storage.objects
                    ADD COLUMN IF NOT EXISTS name_lower text;
            END IF;

            IF NOT has_trigger THEN
                CREATE OR REPLACE TRIGGER set_objects_name_lower
                    BEFORE INSERT OR UPDATE OF name ON storage.objects
                    FOR EACH ROW
                    EXECUTE FUNCTION storage.set_object_name_lower();
            END IF;

            EXIT;
        EXCEPTION
            WHEN lock_not_available THEN
                IF clock_timestamp() >= deadline THEN
                    RAISE;
                END IF;
                PERFORM pg_sleep(greatest(0, least(0.25, extract(epoch FROM deadline - clock_timestamp()))));
                IF clock_timestamp() >= deadline THEN
                    RAISE;
                END IF;
        END;
    END LOOP;

    PERFORM set_config('lock_timeout', previous_lock_timeout, true);
END;
$$;
