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
        SUM(duration_seconds) FILTER (WHERE is_failure) AS failure_downtime_seconds,
        SUM(duration_seconds) AS unplanned_downtime_seconds
    FROM fact_downtime
    WHERE downtime_type = 'unplanned'
      AND started_at >= NOW() - INTERVAL '30 days'
    GROUP BY machine_key
)
SELECT
    machine.machine_id,
    machine.machine_name,
    line.line_name,
    COALESCE(failures.failure_count, 0) AS failures_30d,
    COALESCE(failures.unplanned_downtime_seconds, 0) / 3600.0
        AS unplanned_downtime_hours_30d,
    runtime.run_seconds / NULLIF(failures.failure_count, 0) / 3600.0 AS mtbf_hours,
    failures.failure_downtime_seconds
        / NULLIF(failures.failure_count, 0) / 3600.0 AS mttr_hours,
    risk.risk_score,
    risk.predicted_failure_within_hours,
    risk.scored_at AS risk_scored_at
FROM dim_machine AS machine
JOIN dim_line AS line ON line.line_key = machine.line_key
LEFT JOIN runtime ON runtime.machine_key = machine.machine_key
LEFT JOIN failures ON failures.machine_key = machine.machine_key
LEFT JOIN LATERAL (
    SELECT risk_score, predicted_failure_within_hours, scored_at
    FROM machine_failure_risk
    WHERE machine_key = machine.machine_key
    ORDER BY scored_at DESC
    LIMIT 1
) AS risk ON TRUE
WHERE machine.is_active
ORDER BY risk.risk_score DESC NULLS LAST, unplanned_downtime_hours_30d DESC;
