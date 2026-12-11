SELECT
    date_dimension.calendar_date,
    line.line_name,
    SUM(production.units_produced) AS units_produced,
    SUM(production.good_units) AS good_units,
    SUM(production.run_time_seconds)
        / NULLIF(SUM(production.planned_production_seconds), 0) AS availability,
    SUM(production.ideal_cycle_time_seconds * production.units_produced)
        / NULLIF(SUM(production.run_time_seconds), 0) AS performance,
    SUM(production.good_units)::NUMERIC
        / NULLIF(SUM(production.units_produced), 0) AS quality,
    (SUM(production.run_time_seconds)
        / NULLIF(SUM(production.planned_production_seconds), 0))
        * (SUM(production.ideal_cycle_time_seconds * production.units_produced)
            / NULLIF(SUM(production.run_time_seconds), 0))
        * (SUM(production.good_units)::NUMERIC
            / NULLIF(SUM(production.units_produced), 0)) AS oee,
    SUM(production.material_cost + production.conversion_cost)
        / NULLIF(SUM(production.good_units), 0) AS cost_per_good_unit
FROM fact_production AS production
JOIN dim_date AS date_dimension ON date_dimension.date_key = production.date_key
JOIN dim_line AS line ON line.line_key = production.line_key
WHERE production.event_time >= NOW() - INTERVAL '7 days'
GROUP BY date_dimension.calendar_date, line.line_name
ORDER BY date_dimension.calendar_date, line.line_name;
