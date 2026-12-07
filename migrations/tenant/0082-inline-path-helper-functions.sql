-- storage.foldername, storage.filename and storage.extension are used in RLS
-- policies on storage.objects, for example (storage.foldername(name))[1]. As
-- PL/pgSQL functions they cannot be inlined, so a policy pays one function call
-- per row it checks. Single-expression SQL functions with the same signature,
-- volatility and results can be inlined by the planner, which makes the check
-- about as cheap as writing split_part or path_tokens in the policy.

CREATE OR REPLACE FUNCTION storage.foldername(name text)
    RETURNS text[]
    LANGUAGE sql
    IMMUTABLE
AS $function$
    SELECT (string_to_array(name, '/'))[1 : array_length(string_to_array(name, '/'), 1) - 1]
$function$;

CREATE OR REPLACE FUNCTION storage.filename(name text)
    RETURNS text
    LANGUAGE sql
    IMMUTABLE
AS $function$
    SELECT (string_to_array(name, '/'))[array_length(string_to_array(name, '/'), 1)]
$function$;

CREATE OR REPLACE FUNCTION storage.extension(name text)
    RETURNS text
    LANGUAGE sql
    IMMUTABLE
AS $function$
    SELECT reverse(split_part(reverse((string_to_array(name, '/'))[array_length(string_to_array(name, '/'), 1)]), '.', 1))
$function$;
