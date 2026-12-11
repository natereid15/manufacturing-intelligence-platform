WITH line_day AS (
    SELECT
        production.date_key,
        production.line_key,
        SUM(production.planned_production_seconds) AS planned_seconds,
        SUM(production.run_time_seconds) AS run_seconds,
        SUM(production.ideal_cycle_time_seconds * production.units_produced)
            AS ideal_run_seconds,
        SUM(production.units_produced) AS units_produced,
        SUM(production.good_units) AS good_units
    FROM fact_production AS production
    JOIN dim_date AS date_dimension
        ON date_dimension.date_key = production.date_key
    WHERE date_dimension.calendar_date >= (%(start)s AT TIME ZONE 'UTC')::DATE
      AND date_dimension.calendar_date
          < ((%(end)s AT TIME ZONE 'UTC')::DATE + CASE
              WHEN (%(end)s AT TIME ZONE 'UTC')::TIME > TIME '00:00'
                  THEN 1
              ELSE 0
          END)
    GROUP BY production.date_key, production.line_key
)
INSERT INTO daily_line_kpi (
    date_key,
    line_key,
    planned_seconds,
    run_seconds,
    ideal_run_seconds,
    units_produced,
    good_units,
    availability,
    performance,
    quality,
    oee,
    refreshed_at
)
SELECT
    line_day.date_key,
    line_day.line_key,
    line_day.planned_seconds,
    line_day.run_seconds,
    line_day.ideal_run_seconds,
    line_day.units_produced,
    line_day.good_units,
    line_day.run_seconds / NULLIF(line_day.planned_seconds, 0),
    line_day.ideal_run_seconds / NULLIF(line_day.run_seconds, 0),
    line_day.good_units::NUMERIC / NULLIF(line_day.units_produced, 0),
    (line_day.run_seconds / NULLIF(line_day.planned_seconds, 0))
        * (line_day.ideal_run_seconds / NULLIF(line_day.run_seconds, 0))
        * (line_day.good_units::NUMERIC / NULLIF(line_day.units_produced, 0)),
    NOW()
FROM line_day
ON CONFLICT (date_key, line_key) DO UPDATE
SET planned_seconds = EXCLUDED.planned_seconds,
    run_seconds = EXCLUDED.run_seconds,
    ideal_run_seconds = EXCLUDED.ideal_run_seconds,
    units_produced = EXCLUDED.units_produced,
    good_units = EXCLUDED.good_units,
    availability = EXCLUDED.availability,
    performance = EXCLUDED.performance,
    quality = EXCLUDED.quality,
    oee = EXCLUDED.oee,
    refreshed_at = NOW();
