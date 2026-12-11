INSERT INTO fact_downtime (
    source_event_id,
    date_key,
    machine_key,
    line_key,
    shift_key,
    started_at,
    ended_at,
    duration_seconds,
    downtime_type,
    reason,
    is_failure,
    failure_code
)
SELECT
    event.event_id,
    date_dimension.date_key,
    machine.machine_key,
    machine.line_key,
    shift.shift_key,
    event.event_time,
    event.event_time + make_interval(secs => measurement.interval_seconds::DOUBLE PRECISION),
    measurement.interval_seconds,
    CASE
        WHEN event.payload->>'status' = 'maintenance'
          OR event.payload->>'status' = 'idle'
          OR event.payload->>'stop_reason' = 'changeover'
            THEN 'planned'
        ELSE 'unplanned'
    END,
    COALESCE(event.payload->>'stop_reason', event.payload->>'status'),
    event.payload->>'status' = 'stopped' AND event.payload->>'stop_reason' = 'jam',
    CASE
        WHEN event.payload->>'stop_reason' = 'jam' THEN 'mechanical_jam'
        ELSE NULL
    END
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
CROSS JOIN LATERAL (
    SELECT
        (event.payload->>'event_interval_seconds')::NUMERIC AS interval_seconds
) AS measurement
WHERE event.source = 'machine_event'
  AND event.payload->>'status' IN ('idle', 'stopped', 'maintenance')
  AND event.event_time >= %(start)s
  AND event.event_time < %(end)s
ON CONFLICT (source_event_id) DO NOTHING;
