"""Load validated Parquet events from the S3-compatible lake into PostgreSQL staging."""

from __future__ import annotations

from datetime import UTC, datetime, time, timedelta
from urllib.parse import urlsplit

from factoryiq.config import Settings
from factoryiq.contracts import EventSource
from factoryiq.warehouse.staging import row_to_staged_event


def stage_cleaned_events(
    start: datetime,
    end: datetime,
    settings: Settings | None = None,
    batch_size: int = 2000,
) -> int:
    """Stage cleaned events in ``[start, end)`` and return rows read, including replays."""
    import psycopg
    import pyarrow as pa
    import pyarrow.dataset as ds
    import pyarrow.fs as pafs
    from psycopg.types.json import Jsonb

    if start.tzinfo is None or end.tzinfo is None or end <= start:
        raise ValueError("start and end must be timezone-aware and end must follow start")
    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero")

    config = settings or Settings.from_env()
    endpoint = urlsplit(config.s3_endpoint_url)
    if not endpoint.scheme or not endpoint.netloc:
        raise ValueError("S3_ENDPOINT_URL must include a scheme and host")
    filesystem = pafs.S3FileSystem(
        access_key=config.s3_access_key,
        secret_key=config.s3_secret_key,
        endpoint_override=endpoint.netloc,
        scheme=endpoint.scheme,
        region="us-east-1",
        force_virtual_addressing=False,
    )
    partitioning = ds.partitioning(
        pa.schema(
            [
                pa.field("batch_id", pa.int64()),
                pa.field("event_date", pa.date32()),
            ]
        ),
        flavor="hive",
    )
    sql = """
        INSERT INTO staged_event (
            source, event_id, event_time, payload, source_topic, source_partition, source_offset
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (source, event_id) DO NOTHING
    """
    start_date = start.astimezone(UTC).date()
    end_utc = end.astimezone(UTC)
    end_partition_date = end_utc.date()
    if end_utc.timetz().replace(tzinfo=None) > time.min:
        end_partition_date += timedelta(days=1)
    processed = 0

    with psycopg.connect(
        host=config.postgres_host,
        port=config.postgres_port,
        dbname=config.postgres_db,
        user=config.postgres_user,
        password=config.postgres_password,
    ) as connection, connection.cursor() as cursor:
        for source in EventSource:
            data_path = f"{config.s3_bucket}/cleaned/{source.value}"
            root = filesystem.get_file_info(data_path)
            if root.type == pafs.FileType.NotFound:
                continue
            files = filesystem.get_file_info(pafs.FileSelector(data_path, recursive=True))
            if not any(
                file_info.type == pafs.FileType.File and file_info.path.endswith(".parquet")
                for file_info in files
            ):
                continue

            dataset = ds.dataset(
                data_path,
                filesystem=filesystem,
                format="parquet",
                partitioning=partitioning,
            )
            date_filter = (ds.field("event_date") >= start_date) & (
                ds.field("event_date") < end_partition_date
            )
            scanner = dataset.scanner(filter=date_filter, batch_size=batch_size)
            for record_batch in scanner.to_batches():
                values = [
                    (
                        source_name,
                        event_id,
                        event_time,
                        Jsonb(payload),
                        topic,
                        partition,
                        offset,
                    )
                    for (
                        source_name,
                        event_id,
                        event_time,
                        payload,
                        topic,
                        partition,
                        offset,
                    ) in (
                        row_to_staged_event(source, row)
                        for row in record_batch.to_pylist()
                    )
                ]
                if values:
                    cursor.executemany(sql, values)
                    processed += len(values)

    return processed
