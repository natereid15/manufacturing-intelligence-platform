INSERT INTO fact_maintenance (
    source_event_id,
    work_order_id,
    date_key,
    machine_key,
    line_key,
    shift_key,
    event_time,
    completed_at,
    maintenance_type,
    status,
    labor_hours,
    labor_cost,
    parts_cost,
    failure_code
)
SELECT
    event.event_id,
    event.payload->>'work_order_id',
    date_dimension.date_key,
    machine.machine_key,
    machine.line_key,
    shift.shift_key,
    event.event_time,
    CASE
        WHEN event.payload->>'status' = 'completed' THEN event.event_time
        ELSE NULL
    END,
    event.payload->>'maintenance_type',
    event.payload->>'status',
    (event.payload->>'labor_hours')::NUMERIC,
    (event.payload->>'labor_hours')::NUMERIC * %(labor_rate)s,
    (event.payload->>'parts_cost')::NUMERIC,
    event.payload->>'failure_code'
FROM staged_event AS event
JOIN dim_date AS date_dimension
    ON date_dimension.calendar_date = (event.event_time AT TIME ZONE 'UTC')::DATE
JOIN dim_machine AS machine
    ON machine.machine_id = event.payload->>'machine_id'
JOIN dim_shift AS shift
    ON CASE
        WHEN shift.start_time < shift.end_time THEN
            (event.event_time AT TIME ZONE 'UTC')::TIME >= shift.start_time
            AND (event.event_time AT TIME ZONE 'UTC')::TIME < shift.end_time
        ELSE
            (event.event_time AT TIME ZONE 'UTC')::TIME >= shift.start_time
            OR (event.event_time AT TIME ZONE 'UTC')::TIME < shift.end_time
    END
WHERE event.source = 'maintenance'
  AND event.event_time >= %(start)s
  AND event.event_time < %(end)s
ON CONFLICT (source_event_id) DO NOTHING;
