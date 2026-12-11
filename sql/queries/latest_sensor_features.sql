SELECT
    machine.machine_key,
    machine.machine_id,
    event.event_time,
    (event.payload->>'temperature_c')::DOUBLE PRECISION AS temperature_c,
    (event.payload->>'vibration_mm_s')::DOUBLE PRECISION AS vibration_mm_s,
    (event.payload->>'pressure_bar')::DOUBLE PRECISION AS pressure_bar,
    (event.payload->>'rpm')::DOUBLE PRECISION AS rpm,
    (event.payload->>'power_kw')::DOUBLE PRECISION AS power_kw
FROM staged_event AS event
JOIN dim_machine AS machine
    ON machine.machine_id = event.payload->>'machine_id'
WHERE event.source = 'sensor'
  AND event.event_time >= %(window_start)s
  AND event.payload->>'temperature_c' IS NOT NULL
  AND event.payload->>'vibration_mm_s' IS NOT NULL
  AND event.payload->>'pressure_bar' IS NOT NULL
  AND event.payload->>'rpm' IS NOT NULL
  AND event.payload->>'power_kw' IS NOT NULL
  AND event.event_time <= NOW()
ORDER BY machine.machine_id, event.event_time;
