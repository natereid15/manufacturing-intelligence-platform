BEGIN;

INSERT INTO dim_line (line_id, line_name, factory_id)
VALUES
    ('L-1', 'Assembly Line 1', 'FACTORY-1'),
    ('L-2', 'Assembly Line 2', 'FACTORY-1')
ON CONFLICT (line_id) DO UPDATE
SET line_name = EXCLUDED.line_name,
    factory_id = EXCLUDED.factory_id,
    is_active = TRUE;

INSERT INTO dim_machine (machine_id, machine_name, line_key, is_active)
SELECT seed.machine_id, seed.machine_name, line.line_key, TRUE
FROM (
    VALUES
        ('M-100', 'Press 100', 'L-1'),
        ('M-101', 'CNC 101', 'L-1'),
        ('M-200', 'Press 200', 'L-2'),
        ('M-201', 'CNC 201', 'L-2')
) AS seed (machine_id, machine_name, line_id)
JOIN dim_line AS line ON line.line_id = seed.line_id
ON CONFLICT (machine_id) DO UPDATE
SET machine_name = EXCLUDED.machine_name,
    line_key = EXCLUDED.line_key,
    is_active = TRUE;

INSERT INTO dim_product (
    product_id,
    product_name,
    product_family,
    ideal_cycle_time_seconds,
    material_cost_per_unit,
    conversion_cost_per_unit
)
VALUES
    ('P-ALPHA', 'Alpha Assembly', 'assembly', 22.0, 12.50, 4.25),
    ('P-BRAVO', 'Bravo Assembly', 'assembly', 28.0, 9.75, 5.10),
    ('P-CHARLIE', 'Charlie Assembly', 'assembly', 18.0, 15.00, 3.80)
ON CONFLICT (product_id) DO UPDATE
SET product_name = EXCLUDED.product_name,
    product_family = EXCLUDED.product_family,
    ideal_cycle_time_seconds = EXCLUDED.ideal_cycle_time_seconds,
    material_cost_per_unit = EXCLUDED.material_cost_per_unit,
    conversion_cost_per_unit = EXCLUDED.conversion_cost_per_unit,
    is_active = TRUE;

INSERT INTO dim_shift (shift_code, shift_name, start_time, end_time)
VALUES
    ('DAY', 'Day Shift', '06:00', '14:00'),
    ('EVENING', 'Evening Shift', '14:00', '22:00'),
    ('NIGHT', 'Night Shift', '22:00', '06:00')
ON CONFLICT (shift_code) DO UPDATE
SET shift_name = EXCLUDED.shift_name,
    start_time = EXCLUDED.start_time,
    end_time = EXCLUDED.end_time;

INSERT INTO dim_date (
    date_key,
    calendar_date,
    day_of_week,
    day_name,
    day_of_month,
    day_of_year,
    week_of_year,
    month_number,
    month_name,
    quarter_number,
    calendar_year,
    is_weekend
)
SELECT
    TO_CHAR(calendar_day, 'YYYYMMDD')::INTEGER,
    calendar_day::DATE,
    EXTRACT(ISODOW FROM calendar_day)::SMALLINT,
    TO_CHAR(calendar_day, 'FMDay'),
    EXTRACT(DAY FROM calendar_day)::SMALLINT,
    EXTRACT(DOY FROM calendar_day)::SMALLINT,
    EXTRACT(WEEK FROM calendar_day)::SMALLINT,
    EXTRACT(MONTH FROM calendar_day)::SMALLINT,
    TO_CHAR(calendar_day, 'FMMonth'),
    EXTRACT(QUARTER FROM calendar_day)::SMALLINT,
    EXTRACT(YEAR FROM calendar_day)::SMALLINT,
    EXTRACT(ISODOW FROM calendar_day) IN (6, 7)
FROM GENERATE_SERIES(
    DATE_TRUNC('year', CURRENT_DATE) - INTERVAL '1 year',
    DATE_TRUNC('year', CURRENT_DATE) + INTERVAL '5 years' - INTERVAL '1 day',
    INTERVAL '1 day'
) AS calendar_days (calendar_day)
ON CONFLICT (date_key) DO NOTHING;

COMMIT;
