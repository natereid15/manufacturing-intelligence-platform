BEGIN;

CREATE TABLE IF NOT EXISTS dim_line (
    line_key BIGSERIAL PRIMARY KEY,
    line_id TEXT NOT NULL UNIQUE,
    line_name TEXT NOT NULL,
    factory_id TEXT NOT NULL DEFAULT 'FACTORY-1',
    is_active BOOLEAN NOT NULL DEFAULT TRUE
);

CREATE TABLE IF NOT EXISTS dim_machine (
    machine_key BIGSERIAL PRIMARY KEY,
    machine_id TEXT NOT NULL UNIQUE,
    machine_name TEXT NOT NULL,
    line_key BIGINT NOT NULL REFERENCES dim_line (line_key),
    commissioned_on DATE,
    is_active BOOLEAN NOT NULL DEFAULT TRUE
);

CREATE TABLE IF NOT EXISTS dim_product (
    product_key BIGSERIAL PRIMARY KEY,
    product_id TEXT NOT NULL UNIQUE,
    product_name TEXT NOT NULL,
    product_family TEXT NOT NULL DEFAULT 'general',
    ideal_cycle_time_seconds NUMERIC(10, 4) NOT NULL DEFAULT 20
        CHECK (ideal_cycle_time_seconds > 0),
    material_cost_per_unit NUMERIC(14, 2) NOT NULL DEFAULT 0
        CHECK (material_cost_per_unit >= 0),
    conversion_cost_per_unit NUMERIC(14, 2) NOT NULL DEFAULT 0
        CHECK (conversion_cost_per_unit >= 0),
    is_active BOOLEAN NOT NULL DEFAULT TRUE
);

CREATE TABLE IF NOT EXISTS dim_shift (
    shift_key BIGSERIAL PRIMARY KEY,
    shift_code TEXT NOT NULL UNIQUE,
    shift_name TEXT NOT NULL,
    start_time TIME NOT NULL,
    end_time TIME NOT NULL,
    CHECK (start_time <> end_time)
);

CREATE TABLE IF NOT EXISTS dim_date (
    date_key INTEGER PRIMARY KEY,
    calendar_date DATE NOT NULL UNIQUE,
    day_of_week SMALLINT NOT NULL CHECK (day_of_week BETWEEN 1 AND 7),
    day_name TEXT NOT NULL,
    day_of_month SMALLINT NOT NULL CHECK (day_of_month BETWEEN 1 AND 31),
    day_of_year SMALLINT NOT NULL CHECK (day_of_year BETWEEN 1 AND 366),
    week_of_year SMALLINT NOT NULL CHECK (week_of_year BETWEEN 1 AND 53),
    month_number SMALLINT NOT NULL CHECK (month_number BETWEEN 1 AND 12),
    month_name TEXT NOT NULL,
    quarter_number SMALLINT NOT NULL CHECK (quarter_number BETWEEN 1 AND 4),
    calendar_year SMALLINT NOT NULL,
    is_weekend BOOLEAN NOT NULL,
    is_holiday BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS fact_production (
    production_key BIGSERIAL PRIMARY KEY,
    source_event_id TEXT NOT NULL UNIQUE,
    date_key INTEGER NOT NULL REFERENCES dim_date (date_key),
    machine_key BIGINT NOT NULL REFERENCES dim_machine (machine_key),
    line_key BIGINT NOT NULL REFERENCES dim_line (line_key),
    product_key BIGINT NOT NULL REFERENCES dim_product (product_key),
    shift_key BIGINT NOT NULL REFERENCES dim_shift (shift_key),
    event_time TIMESTAMPTZ NOT NULL,
    units_produced INTEGER NOT NULL CHECK (units_produced >= 0),
    good_units INTEGER NOT NULL CHECK (good_units >= 0 AND good_units <= units_produced),
    run_time_seconds NUMERIC(14, 3) NOT NULL DEFAULT 0 CHECK (run_time_seconds >= 0),
    planned_production_seconds NUMERIC(14, 3) NOT NULL DEFAULT 0
        CHECK (planned_production_seconds >= 0),
    ideal_cycle_time_seconds NUMERIC(10, 4) NOT NULL
        CHECK (ideal_cycle_time_seconds > 0),
    material_cost NUMERIC(14, 2) NOT NULL DEFAULT 0 CHECK (material_cost >= 0),
    conversion_cost NUMERIC(14, 2) NOT NULL DEFAULT 0 CHECK (conversion_cost >= 0)
);

CREATE TABLE IF NOT EXISTS fact_downtime (
    downtime_key BIGSERIAL PRIMARY KEY,
    source_event_id TEXT NOT NULL UNIQUE,
    date_key INTEGER NOT NULL REFERENCES dim_date (date_key),
    machine_key BIGINT NOT NULL REFERENCES dim_machine (machine_key),
    line_key BIGINT NOT NULL REFERENCES dim_line (line_key),
    shift_key BIGINT NOT NULL REFERENCES dim_shift (shift_key),
    started_at TIMESTAMPTZ NOT NULL,
    ended_at TIMESTAMPTZ NOT NULL,
    duration_seconds NUMERIC(14, 3) NOT NULL CHECK (duration_seconds > 0),
    downtime_type TEXT NOT NULL CHECK (downtime_type IN ('planned', 'unplanned')),
    reason TEXT NOT NULL,
    is_failure BOOLEAN NOT NULL DEFAULT FALSE,
    failure_code TEXT,
    CHECK (ended_at > started_at)
);

CREATE TABLE IF NOT EXISTS fact_quality (
    quality_key BIGSERIAL PRIMARY KEY,
    source_event_id TEXT NOT NULL UNIQUE,
    inspection_id TEXT NOT NULL UNIQUE,
    date_key INTEGER NOT NULL REFERENCES dim_date (date_key),
    machine_key BIGINT NOT NULL REFERENCES dim_machine (machine_key),
    line_key BIGINT NOT NULL REFERENCES dim_line (line_key),
    product_key BIGINT NOT NULL REFERENCES dim_product (product_key),
    shift_key BIGINT NOT NULL REFERENCES dim_shift (shift_key),
    event_time TIMESTAMPTZ NOT NULL,
    units_inspected INTEGER NOT NULL CHECK (units_inspected > 0),
    defects_count INTEGER NOT NULL CHECK (defects_count >= 0 AND defects_count <= units_inspected),
    defect_type TEXT,
    disposition TEXT NOT NULL CHECK (disposition IN ('accepted', 'rework', 'scrap'))
);

CREATE TABLE IF NOT EXISTS fact_maintenance (
    maintenance_key BIGSERIAL PRIMARY KEY,
    source_event_id TEXT NOT NULL UNIQUE,
    work_order_id TEXT NOT NULL,
    date_key INTEGER NOT NULL REFERENCES dim_date (date_key),
    machine_key BIGINT NOT NULL REFERENCES dim_machine (machine_key),
    line_key BIGINT NOT NULL REFERENCES dim_line (line_key),
    shift_key BIGINT NOT NULL REFERENCES dim_shift (shift_key),
    event_time TIMESTAMPTZ NOT NULL,
    completed_at TIMESTAMPTZ,
    maintenance_type TEXT NOT NULL CHECK (maintenance_type IN ('scheduled', 'unplanned')),
    status TEXT NOT NULL CHECK (status IN ('open', 'completed')),
    labor_hours NUMERIC(10, 2) NOT NULL CHECK (labor_hours >= 0),
    labor_cost NUMERIC(14, 2) NOT NULL DEFAULT 0 CHECK (labor_cost >= 0),
    parts_cost NUMERIC(14, 2) NOT NULL CHECK (parts_cost >= 0),
    failure_code TEXT
);

CREATE TABLE IF NOT EXISTS fact_inventory_snapshot (
    inventory_key BIGSERIAL PRIMARY KEY,
    source_event_id TEXT NOT NULL UNIQUE,
    date_key INTEGER NOT NULL REFERENCES dim_date (date_key),
    snapshot_time TIMESTAMPTZ NOT NULL,
    item_id TEXT NOT NULL,
    category TEXT NOT NULL
        CHECK (category IN ('raw_material', 'work_in_progress', 'finished_good')),
    quantity NUMERIC(16, 3) NOT NULL CHECK (quantity BETWEEN 0 AND 1000000),
    reorder_level NUMERIC(16, 3) NOT NULL CHECK (reorder_level BETWEEN 0 AND 1000000),
    unit_cost NUMERIC(14, 4) NOT NULL CHECK (unit_cost BETWEEN 0 AND 1000000),
    inventory_value NUMERIC(18, 2)
        GENERATED ALWAYS AS (quantity * unit_cost) STORED
);

CREATE TABLE IF NOT EXISTS staged_event (
    source TEXT NOT NULL CHECK (
        source IN ('sensor', 'machine_event', 'inventory', 'maintenance', 'quality')
    ),
    event_id TEXT NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    payload JSONB NOT NULL,
    source_topic TEXT NOT NULL,
    source_partition INTEGER NOT NULL,
    source_offset BIGINT NOT NULL,
    staged_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (source, event_id),
    UNIQUE (source_topic, source_partition, source_offset)
);

CREATE TABLE IF NOT EXISTS quarantine_event (
    quarantine_key BIGSERIAL PRIMARY KEY,
    source TEXT NOT NULL CHECK (
        source IN ('sensor', 'machine_event', 'inventory', 'maintenance', 'quality')
    ),
    event_id TEXT,
    raw_payload JSONB NOT NULL,
    raw_payload_text TEXT,
    failure_reason TEXT NOT NULL,
    quarantined_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    source_topic TEXT,
    source_partition INTEGER,
    source_offset BIGINT,
    UNIQUE (source_topic, source_partition, source_offset)
);

CREATE TABLE IF NOT EXISTS processed_event (
    source TEXT NOT NULL CHECK (
        source IN ('sensor', 'machine_event', 'inventory', 'maintenance', 'quality')
    ),
    event_id TEXT NOT NULL,
    source_topic TEXT NOT NULL,
    source_partition INTEGER NOT NULL,
    source_offset BIGINT NOT NULL,
    first_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (source, event_id),
    UNIQUE (source_topic, source_partition, source_offset)
);

CREATE TABLE IF NOT EXISTS machine_failure_risk (
    risk_key BIGSERIAL PRIMARY KEY,
    machine_key BIGINT NOT NULL REFERENCES dim_machine (machine_key),
    scored_at TIMESTAMPTZ NOT NULL,
    model_version TEXT NOT NULL,
    risk_score NUMERIC(5, 4) NOT NULL CHECK (risk_score BETWEEN 0 AND 1),
    predicted_failure_within_hours NUMERIC(10, 2)
        CHECK (predicted_failure_within_hours IS NULL OR predicted_failure_within_hours >= 0),
    feature_snapshot JSONB NOT NULL DEFAULT '{}'::JSONB,
    UNIQUE (machine_key, scored_at, model_version)
);

CREATE TABLE IF NOT EXISTS daily_line_kpi (
    date_key INTEGER NOT NULL REFERENCES dim_date (date_key),
    line_key BIGINT NOT NULL REFERENCES dim_line (line_key),
    planned_seconds NUMERIC(16, 3) NOT NULL,
    run_seconds NUMERIC(16, 3) NOT NULL,
    ideal_run_seconds NUMERIC(16, 3) NOT NULL,
    units_produced BIGINT NOT NULL,
    good_units BIGINT NOT NULL,
    availability NUMERIC(12, 6),
    performance NUMERIC(12, 6),
    quality NUMERIC(12, 6),
    oee NUMERIC(12, 6),
    refreshed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (date_key, line_key)
);

CREATE INDEX IF NOT EXISTS idx_fact_production_time_line
    ON fact_production (event_time, line_key);
CREATE INDEX IF NOT EXISTS idx_fact_production_machine_time
    ON fact_production (machine_key, event_time);
CREATE INDEX IF NOT EXISTS idx_fact_downtime_machine_time
    ON fact_downtime (machine_key, started_at);
CREATE INDEX IF NOT EXISTS idx_fact_quality_time_product
    ON fact_quality (event_time, product_key);
CREATE INDEX IF NOT EXISTS idx_fact_maintenance_machine_time
    ON fact_maintenance (machine_key, event_time);
CREATE INDEX IF NOT EXISTS idx_fact_inventory_item_time
    ON fact_inventory_snapshot (item_id, snapshot_time DESC);
CREATE INDEX IF NOT EXISTS idx_quarantine_source_time
    ON quarantine_event (source, quarantined_at DESC);
CREATE INDEX IF NOT EXISTS idx_staged_event_source_time
    ON staged_event (source, event_time);
CREATE INDEX IF NOT EXISTS idx_machine_failure_risk_latest
    ON machine_failure_risk (machine_key, scored_at DESC);

COMMIT;
