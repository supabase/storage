ALTER TABLE storage.objects
ADD COLUMN IF NOT EXISTS name_lower text;

CREATE OR REPLACE FUNCTION storage.set_object_name_lower()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    NEW.name_lower := lower(NEW.name);
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS set_objects_name_lower ON storage.objects;
CREATE TRIGGER set_objects_name_lower
    BEFORE INSERT OR UPDATE OF name ON storage.objects
    FOR EACH ROW
    EXECUTE FUNCTION storage.set_object_name_lower();
