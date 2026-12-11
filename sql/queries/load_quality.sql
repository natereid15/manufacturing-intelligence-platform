INSERT INTO fact_quality (
    source_event_id,
    inspection_id,
    date_key,
    machine_key,
    line_key,
    product_key,
    shift_key,
    event_time,
    units_inspected,
    defects_count,
    defect_type,
    disposition
)
SELECT
    event.event_id,
    event.payload->>'inspection_id',
    date_dimension.date_key,
    machine.machine_key,
    line.line_key,
    product.product_key,
    shift.shift_key,
    event.event_time,
    (event.payload->>'units_inspected')::INTEGER,
    (event.payload->>'defects_count')::INTEGER,
    event.payload->>'defect_type',
    event.payload->>'disposition'
FROM staged_event AS event
JOIN dim_date AS date_dimension
    ON date_dimension.calendar_date = (event.event_time AT TIME ZONE 'UTC')::DATE
JOIN dim_machine AS machine
    ON machine.machine_id = event.payload->>'machine_id'
JOIN dim_line AS line
    ON line.line_id = event.payload->>'line_id'
JOIN dim_product AS product
    ON product.product_id = event.payload->>'product_id'
JOIN dim_shift AS shift
    ON CASE
        WHEN shift.start_time < shift.end_time THEN
            (event.event_time AT TIME ZONE 'UTC')::TIME >= shift.start_time
            AND (event.event_time AT TIME ZONE 'UTC')::TIME < shift.end_time
        ELSE
            (event.event_time AT TIME ZONE 'UTC')::TIME >= shift.start_time
            OR (event.event_time AT TIME ZONE 'UTC')::TIME < shift.end_time
    END
WHERE event.source = 'quality'
  AND event.event_time >= %(start)s
  AND event.event_time < %(end)s
ON CONFLICT (source_event_id) DO NOTHING;
