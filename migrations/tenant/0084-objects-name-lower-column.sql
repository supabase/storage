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
    attempt INTEGER := 0;
    max_attempts CONSTANT INTEGER := 10;
BEGIN
    LOOP
        attempt := attempt + 1;
        BEGIN
            SET LOCAL lock_timeout = '2s';

            ALTER TABLE storage.objects
                ADD COLUMN IF NOT EXISTS name_lower text;

            CREATE OR REPLACE TRIGGER set_objects_name_lower
                BEFORE INSERT OR UPDATE OF name ON storage.objects
                FOR EACH ROW
                EXECUTE FUNCTION storage.set_object_name_lower();

            SET LOCAL lock_timeout = DEFAULT;
            EXIT;
        EXCEPTION
            WHEN lock_not_available THEN
                IF attempt >= max_attempts THEN
                    RAISE;
                END IF;
                PERFORM pg_sleep(0.5);
        END;
    END LOOP;
END;
$$;
