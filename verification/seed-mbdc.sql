-- The fixture TESTEQ instrument existed during the synthetic historical query window.
UPDATE provider_instrument_mappings
SET effective_from = LEAST(effective_from, '2024-01-01T00:00:00Z')
WHERE provider = 'KITE' AND provider_instrument_id = '421633' AND mapping_status = 'ACTIVE'
  AND to_regclass('kite_contract_vintage') IS NULL;
INSERT INTO special_trading_sessions (session_date, trading_start, trading_end, reason, affected_segments, session_type)
VALUES ((now() at time zone 'Asia/Kolkata')::date, '00:00:00', '23:59:59', 'BSS binary fixture',
        ARRAY['NSE_EQUITY','NSE_FNO'], 'OTHER')
ON CONFLICT (session_date) DO UPDATE SET affected_segments = EXCLUDED.affected_segments, session_type = EXCLUDED.session_type
WHERE special_trading_sessions.reason = 'BSS binary fixture';
