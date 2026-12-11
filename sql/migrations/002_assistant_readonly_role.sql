DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'factoryiq_readonly') THEN
        CREATE ROLE factoryiq_readonly LOGIN;
    END IF;
END
$$;

ALTER ROLE factoryiq_readonly PASSWORD :'assistant_password';
GRANT CONNECT ON DATABASE :"database_name" TO factoryiq_readonly;
GRANT USAGE ON SCHEMA public TO factoryiq_readonly;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO factoryiq_readonly;
ALTER DEFAULT PRIVILEGES IN SCHEMA public
    GRANT SELECT ON TABLES TO factoryiq_readonly;
