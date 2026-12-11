INSERT INTO fact_inventory_snapshot (
    source_event_id,
    date_key,
    snapshot_time,
    item_id,
    category,
    quantity,
    reorder_level,
    unit_cost
)
SELECT
    event.event_id,
    date_dimension.date_key,
    event.event_time,
    event.payload->>'item_id',
    event.payload->>'category',
    (event.payload->>'quantity')::NUMERIC,
    (event.payload->>'reorder_level')::NUMERIC,
    (event.payload->>'unit_cost')::NUMERIC
FROM staged_event AS event
JOIN dim_date AS date_dimension
    ON date_dimension.calendar_date = (event.event_time AT TIME ZONE 'UTC')::DATE
WHERE event.source = 'inventory'
  AND event.event_time >= %(start)s
  AND event.event_time < %(end)s
ON CONFLICT (source_event_id) DO NOTHING;
