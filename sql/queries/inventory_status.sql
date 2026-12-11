WITH latest_inventory AS (
    SELECT DISTINCT ON (item_id)
        item_id,
        category,
        quantity,
        reorder_level,
        unit_cost,
        inventory_value,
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
    inventory_value,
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
