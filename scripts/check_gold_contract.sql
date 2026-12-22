-- DATA-21 read-only full snapshot. Any differences block acceptance.
WITH scope AS (
 SELECT NULLIF(current_setting('dataforge.replay_scope',true),'')::jsonb AS cfg
), keys AS (
 SELECT (pair->>0)::date AS day, pair->>1 AS currency
 FROM scope, jsonb_array_elements(cfg->'keys') AS pair
), selected AS (
 SELECT DISTINCT booking_id FROM canonical_booking_events,scope
 WHERE btrim(booking_id)<>'' AND (event_time AT TIME ZONE 'UTC')::date
 BETWEEN (cfg->>'start')::date AND (cfg->>'end')::date
), ranked AS (
 SELECT *, row_number() OVER (PARTITION BY booking_id ORDER BY event_time DESC,
 updated_at DESC, source_partition DESC, source_offset DESC, event_id DESC) AS rn,
 count(*) OVER (PARTITION BY booking_id) AS event_count
 FROM canonical_booking_events WHERE btrim(booking_id)<>''
), latest AS (
 SELECT booking_id,(event_time AT TIME ZONE 'UTC')::date AS event_time,event_type,amount_cents,currency_code,event_count
 FROM ranked WHERE rn=1 AND NOT is_deleted
), expected AS (
 SELECT * FROM latest WHERE (SELECT cfg IS NULL FROM scope)
 OR booking_id IN (TABLE selected) OR (event_time,currency_code) IN (TABLE keys)
), actual AS (
 SELECT booking_id,date_key,booking_status,amount_cents,currency_code,source_events FROM cdc_fact_booking_state
 WHERE (SELECT cfg IS NULL FROM scope) OR booking_id IN (TABLE selected)
 OR (date_key,currency_code) IN (TABLE keys)
), fact_diff AS (
 (TABLE expected EXCEPT ALL TABLE actual) UNION ALL (TABLE actual EXCEPT ALL TABLE expected)
), totals AS (
 SELECT event_time,currency_code,coalesce(sum(amount_cents) FILTER (WHERE event_type='paid'),0),
 count(*) FILTER (WHERE event_type='paid'),count(*) FILTER (WHERE event_type='cancelled'),sum(event_count)
 FROM expected GROUP BY 1,2
), gold AS (
 SELECT event_date,currency_code,revenue_cents,paid_bookings,cancelled_bookings,source_events FROM cdc_gold_daily_revenue
 WHERE (SELECT cfg IS NULL FROM scope) OR (event_date,currency_code) IN (TABLE keys)
), gold_diff AS (
 (TABLE totals EXCEPT ALL TABLE gold) UNION ALL (TABLE gold EXCEPT ALL TABLE totals)
)
SELECT (SELECT count(*) FROM actual) AS facts, (SELECT count(*) FROM gold) AS grains,
 (SELECT count(*) FROM fact_diff) + (SELECT count(*) FROM scope WHERE cfg IS NOT NULL AND
   EXISTS ((TABLE selected EXCEPT SELECT jsonb_array_elements_text(cfg->'ids'))
   UNION ALL (SELECT jsonb_array_elements_text(cfg->'ids') EXCEPT TABLE selected))) AS fact_diff,(SELECT count(*) FROM gold_diff) AS gold_diff,
 (SELECT count(*) FROM actual a LEFT JOIN dim_date d USING(date_key) WHERE d.date_key IS NULL) AS missing_dates,
 (SELECT count(*) FROM gold g WHERE NOT (g IS NOT NULL) OR currency_code NOT IN ('EUR','USD')) AS invalid_rows,
 (SELECT max(updated_at) FROM canonical_booking_events WHERE (SELECT cfg IS NULL FROM scope) OR booking_id IN (TABLE selected)) AS source_watermark,
 (SELECT coalesce(min(updated_at)<now()-interval '24 hours',true) FROM cdc_gold_daily_revenue WHERE (SELECT cfg IS NULL FROM scope) OR (event_date,currency_code) IN (TABLE keys)) AS stale_24h;
