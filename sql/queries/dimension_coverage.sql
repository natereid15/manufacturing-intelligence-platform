SELECT COUNT(*)
FROM staged_event AS event
LEFT JOIN dim_date AS date_dimension
    ON date_dimension.calendar_date = (event.event_time AT TIME ZONE 'UTC')::DATE
LEFT JOIN dim_machine AS machine
    ON machine.machine_id = event.payload->>'machine_id'
LEFT JOIN dim_line AS line
    ON line.line_key = COALESCE(
        machine.line_key,
        (SELECT line_key FROM dim_line WHERE line_id = event.payload->>'line_id')
    )
LEFT JOIN dim_product AS product
    ON product.product_id = event.payload->>'product_id'
LEFT JOIN dim_shift AS shift
    ON CASE
        WHEN shift.start_time < shift.end_time THEN
            (event.event_time AT TIME ZONE 'UTC')::TIME >= shift.start_time
            AND (event.event_time AT TIME ZONE 'UTC')::TIME < shift.end_time
        ELSE
            (event.event_time AT TIME ZONE 'UTC')::TIME >= shift.start_time
            OR (event.event_time AT TIME ZONE 'UTC')::TIME < shift.end_time
    END
WHERE event.source = %(source)s
  AND event.event_time >= %(start)s
  AND event.event_time < %(end)s
  AND (
      date_dimension.date_key IS NULL
      OR (%(needs_machine)s AND machine.machine_key IS NULL)
      OR (%(needs_line)s AND line.line_key IS NULL)
      OR (%(needs_product)s AND product.product_key IS NULL)
      OR (%(needs_shift)s AND shift.shift_key IS NULL)
      OR (
          %(needs_line)s
          AND event.payload->>'line_id' IS NOT NULL
          AND line.line_id <> event.payload->>'line_id'
      )
  );
