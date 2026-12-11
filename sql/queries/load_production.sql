INSERT INTO fact_production (
    source_event_id,
    date_key,
    machine_key,
    line_key,
    product_key,
    shift_key,
    event_time,
    units_produced,
    good_units,
    run_time_seconds,
    planned_production_seconds,
    ideal_cycle_time_seconds,
    material_cost,
    conversion_cost
)
SELECT
    event.event_id,
    date_dimension.date_key,
    machine.machine_key,
    line.line_key,
    product.product_key,
    shift.shift_key,
    event.event_time,
    measurement.units_produced,
    measurement.good_units,
    CASE
        WHEN event.payload->>'status' = 'running'
            THEN LEAST(
                measurement.interval_seconds,
                measurement.units_produced * measurement.cycle_time_seconds
            )
        ELSE 0
    END,
    CASE
        WHEN event.payload->>'status' = 'maintenance' THEN 0
        ELSE measurement.interval_seconds
    END,
    product.ideal_cycle_time_seconds,
    measurement.units_produced * product.material_cost_per_unit,
    measurement.units_produced * product.conversion_cost_per_unit
FROM staged_event AS event
JOIN dim_date AS date_dimension
    ON date_dimension.calendar_date = (event.event_time AT TIME ZONE 'UTC')::DATE
JOIN dim_machine AS machine
    ON machine.machine_id = event.payload->>'machine_id'
JOIN dim_line AS line
    ON line.line_key = machine.line_key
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
CROSS JOIN LATERAL (
    SELECT
        (event.payload->>'units_produced')::INTEGER AS units_produced,
        (event.payload->>'good_units')::INTEGER AS good_units,
        (event.payload->>'event_interval_seconds')::NUMERIC AS interval_seconds,
        (event.payload->>'cycle_time_seconds')::NUMERIC AS cycle_time_seconds
) AS measurement
WHERE event.source = 'machine_event'
  AND event.event_time >= %(start)s
  AND event.event_time < %(end)s
ON CONFLICT (source_event_id) DO NOTHING;
