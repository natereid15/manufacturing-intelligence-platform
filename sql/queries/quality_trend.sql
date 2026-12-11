SELECT
    date_dimension.calendar_date,
    product.product_id,
    SUM(quality.defects_count) AS defects,
    SUM(quality.units_inspected) AS units_inspected,
    SUM(quality.defects_count)::NUMERIC
        / NULLIF(SUM(quality.units_inspected), 0) AS defect_rate
FROM fact_quality AS quality
JOIN dim_date AS date_dimension ON date_dimension.date_key = quality.date_key
JOIN dim_product AS product ON product.product_key = quality.product_key
WHERE quality.event_time >= NOW() - INTERVAL '30 days'
GROUP BY date_dimension.calendar_date, product.product_id
ORDER BY date_dimension.calendar_date, product.product_id;
