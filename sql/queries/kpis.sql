-- OEE by line and day over the last seven calendar days.
WITH line_day AS (
    SELECT
        d.calendar_date,
        l.line_name,
        SUM(p.planned_production_seconds) AS planned_seconds,
        SUM(p.run_time_seconds) AS run_seconds,
        SUM(p.ideal_cycle_time_seconds * p.units_produced) AS ideal_run_seconds,
        SUM(p.good_units) AS good_units,
        SUM(p.units_produced) AS total_units
    FROM fact_production AS p
    JOIN dim_date AS d ON d.date_key = p.date_key
    JOIN dim_line AS l ON l.line_key = p.line_key
    WHERE d.calendar_date >= CURRENT_DATE - INTERVAL '6 days'
      AND d.calendar_date <= CURRENT_DATE
    GROUP BY d.calendar_date, l.line_name
)
SELECT
    calendar_date,
    line_name,
    run_seconds / NULLIF(planned_seconds, 0) AS availability,
    ideal_run_seconds / NULLIF(run_seconds, 0) AS performance,
    good_units::NUMERIC / NULLIF(total_units, 0) AS quality,
    (run_seconds / NULLIF(planned_seconds, 0))
        * (ideal_run_seconds / NULLIF(run_seconds, 0))
        * (good_units::NUMERIC / NULLIF(total_units, 0)) AS oee
FROM line_day
ORDER BY calendar_date DESC, line_name;

-- Largest unplanned downtime contributors by line and reason over the last seven days.
SELECT
    l.line_name,
    d.reason,
    COUNT(*) AS downtime_events,
    SUM(d.duration_seconds) / 3600.0 AS downtime_hours
FROM fact_downtime AS d
JOIN dim_line AS l ON l.line_key = d.line_key
WHERE d.downtime_type = 'unplanned'
  AND d.started_at >= NOW() - INTERVAL '7 days'
GROUP BY l.line_name, d.reason
ORDER BY downtime_hours DESC
LIMIT 10;

-- Machine MTBF and MTTR in hours, using unplanned downtime flagged as a failure.
WITH runtime AS (
    SELECT machine_key, SUM(run_time_seconds) AS run_seconds
    FROM fact_production
    WHERE event_time >= NOW() - INTERVAL '30 days'
    GROUP BY machine_key
),
failures AS (
    SELECT
        machine_key,
        COUNT(*) FILTER (WHERE is_failure) AS failure_count,
        SUM(duration_seconds) FILTER (WHERE is_failure) AS failure_downtime_seconds
    FROM fact_downtime
    WHERE downtime_type = 'unplanned'
      AND started_at >= NOW() - INTERVAL '30 days'
    GROUP BY machine_key
)
SELECT
    m.machine_id,
    COALESCE(f.failure_count, 0) AS failures,
    r.run_seconds / NULLIF(f.failure_count, 0) / 3600.0 AS mtbf_hours,
    f.failure_downtime_seconds / NULLIF(f.failure_count, 0) / 3600.0 AS mttr_hours
FROM dim_machine AS m
LEFT JOIN runtime AS r ON r.machine_key = m.machine_key
LEFT JOIN failures AS f ON f.machine_key = m.machine_key
ORDER BY failures DESC, m.machine_id;

-- Defect rate by product over the last 30 days.
SELECT
    p.product_id,
    SUM(q.defects_count)::NUMERIC / NULLIF(SUM(q.units_inspected), 0) AS defect_rate,
    SUM(q.defects_count) AS defects,
    SUM(q.units_inspected) AS inspected
FROM fact_quality AS q
JOIN dim_product AS p ON p.product_key = q.product_key
WHERE q.event_time >= NOW() - INTERVAL '30 days'
GROUP BY p.product_id
ORDER BY defect_rate DESC NULLS LAST;

-- Recorded production cost per good unit by line over the last 30 days.
SELECT
    l.line_name,
    SUM(p.material_cost + p.conversion_cost)
        / NULLIF(SUM(p.good_units), 0) AS cost_per_good_unit,
    SUM(p.material_cost + p.conversion_cost) AS total_cost,
    SUM(p.good_units) AS good_units
FROM fact_production AS p
JOIN dim_line AS l ON l.line_key = p.line_key
WHERE p.event_time >= NOW() - INTERVAL '30 days'
GROUP BY l.line_name
ORDER BY cost_per_good_unit DESC NULLS LAST;

-- Approximate 30-day inventory turnover: recorded material consumption cost
-- divided by average end-of-day inventory value for each item.
WITH daily_inventory AS (
    SELECT DISTINCT ON (item_id, date_key)
        item_id,
        date_key,
        inventory_value
    FROM fact_inventory_snapshot
    WHERE snapshot_time >= NOW() - INTERVAL '30 days'
    ORDER BY item_id, date_key, snapshot_time DESC
),
consumption AS (
    SELECT SUM(material_cost) AS material_cost
    FROM fact_production
    WHERE event_time >= NOW() - INTERVAL '30 days'
),
average_inventory AS (
    SELECT AVG(inventory_value) AS average_value
    FROM daily_inventory
)
SELECT consumption.material_cost / NULLIF(average_inventory.average_value, 0) AS inventory_turnover
FROM consumption
CROSS JOIN average_inventory;

-- Latest stock level and reorder risk for each item.
WITH latest_inventory AS (
    SELECT DISTINCT ON (item_id)
        item_id,
        category,
        quantity,
        reorder_level,
        unit_cost,
        snapshot_time
    FROM fact_inventory_snapshot
    ORDER BY item_id, snapshot_time DESC
)
SELECT
    item_id,
    category,
    quantity,
    reorder_level,
    unit_cost,
    quantity * unit_cost AS inventory_value,
    snapshot_time,
    CASE
        WHEN quantity <= reorder_level THEN 'reorder'
        WHEN quantity <= reorder_level * 1.25 THEN 'watch'
        ELSE 'healthy'
    END AS stockout_risk
FROM latest_inventory
ORDER BY
    CASE
        WHEN quantity <= reorder_level THEN 1
        WHEN quantity <= reorder_level * 1.25 THEN 2
        ELSE 3
    END,
    item_id;
