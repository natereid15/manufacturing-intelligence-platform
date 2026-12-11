import pytest

from factoryiq.config import Settings


def test_settings_use_local_defaults() -> None:
    settings = Settings.from_env({})

    assert settings.postgres_host == "localhost"
    assert settings.postgres_port == 5432
    assert settings.kafka_bootstrap_servers == "localhost:9092"
    assert settings.s3_endpoint_url == "http://localhost:9000"


def test_settings_read_environment_mapping() -> None:
    settings = Settings.from_env(
        {
            "POSTGRES_DB": "factory_test",
            "POSTGRES_PORT": "5544",
            "KAFKA_BOOTSTRAP_SERVERS": "broker:29092",
        }
    )

    assert settings.postgres_db == "factory_test"
    assert settings.postgres_port == 5544
    assert settings.kafka_bootstrap_servers == "broker:29092"


def test_settings_reject_non_integer_postgres_port() -> None:
    with pytest.raises(ValueError, match="POSTGRES_PORT must be an integer"):
        Settings.from_env({"POSTGRES_PORT": "not-a-port"})


@pytest.mark.parametrize("port", [0, 65536])
def test_settings_reject_out_of_range_postgres_port(port: int) -> None:
    with pytest.raises(ValueError, match="between 1 and 65535"):
        Settings.from_env({"POSTGRES_PORT": str(port)})
