SELECT
    machine.machine_id,
    machine.machine_name,
    line.line_name,
    risk.risk_score,
    risk.predicted_failure_within_hours,
    risk.scored_at,
    risk.model_version
FROM dim_machine AS machine
JOIN dim_line AS line ON line.line_key = machine.line_key
LEFT JOIN LATERAL (
    SELECT
        risk_score,
        predicted_failure_within_hours,
        scored_at,
        model_version
    FROM machine_failure_risk
    WHERE machine_key = machine.machine_key
    ORDER BY scored_at DESC
    LIMIT 1
) AS risk ON TRUE
WHERE machine.is_active
ORDER BY line.line_name, machine.machine_id;
