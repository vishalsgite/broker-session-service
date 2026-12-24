-- Existing singleton scopes, encrypted generations and process claims stay in place.
ALTER TABLE session_scope DROP CONSTRAINT session_scope_provider_check,
    DROP CONSTRAINT session_scope_connection_ceiling_check,
    ADD CONSTRAINT session_scope_provider_budget CHECK (
        (provider = 'KITE' AND connection_ceiling BETWEEN 1 AND 3) OR
        (provider = 'DHAN' AND connection_ceiling BETWEEN 1 AND 5));
ALTER TABLE socket_allocation DROP CONSTRAINT socket_allocation_slots_check,
    ADD CONSTRAINT socket_allocation_slots_check CHECK (slots BETWEEN 0 AND 5);

-- Enforce the immutable provider budget even for direct allocation writes.
CREATE FUNCTION check_socket_budget() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE ceiling integer;
BEGIN
    SELECT connection_ceiling INTO STRICT ceiling FROM session_scope WHERE singleton FOR UPDATE;
    IF NEW.slots + (SELECT coalesce(sum(slots),0) FROM socket_allocation WHERE consumer_id <> NEW.consumer_id) > ceiling THEN
        RAISE EXCEPTION 'BSS socket budget exceeded';
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER enforce_socket_budget BEFORE INSERT OR UPDATE OF slots ON socket_allocation
    FOR EACH ROW EXECUTE FUNCTION check_socket_budget();
