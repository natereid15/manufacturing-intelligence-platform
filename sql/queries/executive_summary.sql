WITH production AS (
    SELECT
        COALESCE(SUM(planned_production_seconds), 0) AS planned_seconds,
        COALESCE(SUM(run_time_seconds), 0) AS run_seconds,
        COALESCE(SUM(ideal_cycle_time_seconds * units_produced), 0) AS ideal_run_seconds,
        COALESCE(SUM(units_produced), 0) AS units_produced,
        COALESCE(SUM(good_units), 0) AS good_units,
        COALESCE(SUM(material_cost + conversion_cost), 0) AS total_cost
    FROM fact_production
    WHERE event_time >= NOW() - INTERVAL '7 days'
),
quality AS (
    SELECT
        COALESCE(SUM(defects_count), 0) AS defects,
        COALESCE(SUM(units_inspected), 0) AS units_inspected
    FROM fact_quality
    WHERE event_time >= NOW() - INTERVAL '7 days'
),
downtime AS (
    SELECT COALESCE(SUM(duration_seconds), 0) AS unplanned_seconds
    FROM fact_downtime
    WHERE downtime_type = 'unplanned'
      AND started_at >= NOW() - INTERVAL '7 days'
)
SELECT
    production.units_produced,
    production.good_units,
    production.run_seconds / NULLIF(production.planned_seconds, 0) AS availability,
    production.ideal_run_seconds / NULLIF(production.run_seconds, 0) AS performance,
    production.good_units::NUMERIC / NULLIF(production.units_produced, 0) AS production_quality,
    (production.run_seconds / NULLIF(production.planned_seconds, 0))
        * (production.ideal_run_seconds / NULLIF(production.run_seconds, 0))
        * (production.good_units::NUMERIC / NULLIF(production.units_produced, 0)) AS oee,
    quality.defects::NUMERIC / NULLIF(quality.units_inspected, 0) AS defect_rate,
    production.total_cost / NULLIF(production.good_units, 0) AS cost_per_good_unit,
    downtime.unplanned_seconds / 3600.0 AS unplanned_downtime_hours
FROM production
CROSS JOIN quality
CROSS JOIN downtime;
