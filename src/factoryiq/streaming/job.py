"""Consume FactoryIQ Kafka topics, validate events, and persist lake outputs."""

from __future__ import annotations

import argparse
import logging
from collections.abc import Iterator
from datetime import timedelta
from itertools import chain
from typing import Any

from factoryiq.config import Settings
from factoryiq.contracts import EventSource
from factoryiq.streaming.spark_schema import spark_schema
from factoryiq.streaming.validation import parse_json_payload, validate_payload

LOGGER = logging.getLogger("factoryiq.streaming")


def create_spark_session(settings: Settings) -> Any:
    """Create a local Spark session with Kafka and S3A connectors configured."""
    import pyspark
    from pyspark.sql import SparkSession

    spark_version = pyspark.__version__
    spark_major = int(spark_version.split(".", maxsplit=1)[0])
    scala_version = "2.13" if spark_major >= 4 else "2.12"
    hadoop_aws_version = "3.4.1" if spark_major >= 4 else "3.3.4"
    packages = ",".join(
        (
            f"org.apache.spark:spark-sql-kafka-0-10_{scala_version}:{spark_version}",
            f"org.apache.hadoop:hadoop-aws:{hadoop_aws_version}",
        )
    )
    ssl_enabled = settings.s3_endpoint_url.startswith("https://")

    return (
        SparkSession.builder.appName("FactoryIQ-streaming")
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars.packages", packages)
        .config("spark.hadoop.fs.s3a.endpoint", settings.s3_endpoint_url)
        .config("spark.hadoop.fs.s3a.access.key", settings.s3_access_key)
        .config("spark.hadoop.fs.s3a.secret.key", settings.s3_secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(ssl_enabled).lower())
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .getOrCreate()
    )


def _validated_stream(spark: Any, source: EventSource, settings: Settings, max_lateness: int) -> Any:
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType

    schema = spark_schema(source)
    validate_udf = F.udf(
        lambda raw: validate_payload(
            source,
            raw,
            max_lateness=timedelta(minutes=max_lateness),
        ),
        StringType(),
    )
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
        .option("subscribe", source.topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 10000)
        .load()
        .select(
            F.col("topic"),
            F.col("partition"),
            F.col("offset"),
            F.col("timestamp"),
            F.col("value").cast("string").alias("raw_payload"),
        )
        .withColumn("event", F.from_json(F.col("raw_payload"), schema))
        .withColumn("schema_failure", validate_udf(F.col("raw_payload")))
    )


def _write_batch(
    dataframe: Any,
    base_path: str,
    batch_id: int,
    file_format: str,
    partition_by: list[str] | None = None,
) -> None:
    batch_path = f"{base_path}/batch_id={batch_id:020d}"
    writer = dataframe.write.format(file_format).mode("overwrite")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.save(batch_path)


def _write_quarantine(dataframe: Any, source: EventSource, settings: Settings) -> None:
    import psycopg
    from psycopg.types.json import Jsonb

    sql = """
        INSERT INTO quarantine_event (
            source, event_id, raw_payload, raw_payload_text, failure_reason,
            source_topic, source_partition, source_offset
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (source_topic, source_partition, source_offset) DO NOTHING
    """

    def write_partition(rows: Iterator[Any]) -> None:
        first = next(rows, None)
        if first is None:
            return

        def parameters(row: Any) -> tuple[Any, ...]:
            raw_payload = row.raw_payload
            if raw_payload is None:
                parsed_payload = Jsonb({"_raw_text": None})
            else:
                try:
                    parsed_payload = Jsonb(parse_json_payload(raw_payload))
                except ValueError:
                    parsed_payload = Jsonb({"_raw_text": raw_payload})
            return (
                source.value,
                row.event_id,
                parsed_payload,
                raw_payload,
                row.failure_reason,
                row.topic,
                row.partition,
                row.offset,
            )

        with psycopg.connect(
            host=settings.postgres_host,
            port=settings.postgres_port,
            dbname=settings.postgres_db,
            user=settings.postgres_user,
            password=settings.postgres_password,
        ) as connection, connection.cursor() as cursor:
            cursor.executemany(sql, (parameters(row) for row in chain((first,), rows)))

    dataframe.foreachPartition(write_partition)


def _record_event_ids(batch: Any, source: EventSource, settings: Settings) -> set[str]:
    import psycopg
    from pyspark.sql import functions as F

    records = (
        batch.filter(F.col("event.event_id").isNotNull())
        .select(
            F.col("event.event_id").alias("event_id"),
            "topic",
            "partition",
            "offset",
            "timestamp",
        )
        .distinct()
        .collect()
    )
    first_records: dict[str, tuple[str, int, int, Any]] = {}

    def order_key(record: tuple[str, int, int, Any]) -> tuple[float, int, int]:
        _, partition, offset, timestamp = record
        return (timestamp.timestamp() if timestamp is not None else 0, partition, offset)

    for row in records:
        candidate = (row.topic, row.partition, row.offset, row.timestamp)
        current = first_records.get(row.event_id)
        if current is None or order_key(candidate) < order_key(current):
            first_records[row.event_id] = candidate

    if not first_records:
        return set()

    event_ids = list(first_records)
    with psycopg.connect(
        host=settings.postgres_host,
        port=settings.postgres_port,
        dbname=settings.postgres_db,
        user=settings.postgres_user,
        password=settings.postgres_password,
    ) as connection, connection.cursor() as cursor:
        cursor.execute(
            """
                SELECT event_id, source_topic, source_partition, source_offset
                FROM processed_event
                WHERE source = %s AND event_id = ANY(%s)
            """,
            (source.value, event_ids),
        )
        previous = {
            row[0]: (row[1], row[2], row[3])
            for row in cursor.fetchall()
        }
        cursor.executemany(
            """
                INSERT INTO processed_event (
                    source, event_id, source_topic, source_partition, source_offset
                )
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (source, event_id) DO NOTHING
            """,
            (
                (source.value, event_id, topic, partition, offset)
                for event_id, (topic, partition, offset, _) in first_records.items()
            ),
        )

    return {
        event_id
        for event_id, (topic, partition, offset, _) in first_records.items()
        if event_id in previous and previous[event_id] != (topic, partition, offset)
    }


def _process_batch(
    batch: Any,
    batch_id: int,
    source: EventSource,
    settings: Settings,
) -> None:
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    previously_seen_ids = _record_event_ids(batch, source, settings)
    previously_seen_expression = (
        F.col("event.event_id").isin(*previously_seen_ids)
        if previously_seen_ids
        else F.lit(False)
    )
    batch = batch.withColumn(
        "_duplicate_rank",
        F.row_number()
        .over(
            Window.partitionBy(F.col("event.event_id")).orderBy(
                F.col("timestamp"), F.col("partition"), F.col("offset")
            )
        ),
    ).withColumn(
        "_duplicate_failure",
        F.when(
            F.col("event.event_id").isNotNull()
            & ((F.col("_duplicate_rank") > 1) | previously_seen_expression),
            F.lit("duplicate event_id already observed on Kafka topic"),
        ),
    )
    batch = batch.withColumn(
        "failure_reason",
        F.concat_ws("; ", F.col("schema_failure"), F.col("_duplicate_failure")),
    ).withColumn(
        "failure_reason",
        F.when(F.length(F.col("failure_reason")) == 0, F.lit(None)).otherwise(
            F.col("failure_reason")
        ),
    )

    raw_path = f"s3a://{settings.s3_bucket}/raw/{source.value}"
    _write_batch(
        batch.select("topic", "partition", "offset", "timestamp", "raw_payload"),
        raw_path,
        batch_id,
        "json",
    )

    rejected = batch.filter(F.col("failure_reason").isNotNull()).select(
        F.col("event.event_id").alias("event_id"),
        "raw_payload",
        "failure_reason",
        "topic",
        "partition",
        "offset",
    )
    _write_quarantine(rejected, source, settings)

    accepted = (
        batch.filter(F.col("failure_reason").isNull())
        .select(
            F.col("event.*"),
            F.to_date(F.to_timestamp(F.col("event.event_time"))).alias("event_date"),
            F.col("timestamp").alias("kafka_timestamp"),
            "topic",
            "partition",
            "offset",
        )
    )
    _write_batch(
        accepted,
        f"s3a://{settings.s3_bucket}/cleaned/{source.value}",
        batch_id,
        "parquet",
        partition_by=["event_date"],
    )


def _start_sensor_aggregation(
    spark: Any,
    stream: Any,
    settings: Settings,
    checkpoint_dir: str,
    trigger_seconds: int,
    max_lateness: int,
) -> Any:
    from pyspark.sql import functions as F

    sensor_events = (
        stream.filter(F.col("schema_failure").isNull())
        .withColumn("event_time_ts", F.to_timestamp(F.col("event.event_time")))
        .withWatermark("event_time_ts", f"{max_lateness} minutes")
        .dropDuplicatesWithinWatermark(["event.event_id"])
    )
    averages = sensor_events.groupBy(
        F.window(F.col("event_time_ts"), "5 minutes"),
        F.col("event.machine_id"),
        F.col("event.line_id"),
    ).agg(
        F.avg("event.temperature_c").alias("avg_temperature_c"),
        F.avg("event.vibration_mm_s").alias("avg_vibration_mm_s"),
        F.avg("event.pressure_bar").alias("avg_pressure_bar"),
        F.avg("event.rpm").alias("avg_rpm"),
        F.avg("event.power_kw").alias("avg_power_kw"),
        F.count("*").alias("event_count"),
    )
    return (
        averages.writeStream.outputMode("append")
        .option("checkpointLocation", f"{checkpoint_dir}/sensor_5m")
        .trigger(processingTime=f"{trigger_seconds} seconds")
        .foreachBatch(
            lambda dataframe, batch_id: _write_batch(
                dataframe,
                f"s3a://{settings.s3_bucket}/curated/sensor_5m",
                batch_id,
                "parquet",
            )
        )
        .start()
    )


def start_pipeline(
    sources: list[EventSource],
    *,
    max_lateness: int = 5,
    trigger_seconds: int = 10,
    checkpoint_dir: str = ".local/spark-checkpoints",
) -> None:
    """Start streaming validation and sensor windows for selected Kafka topics."""
    if max_lateness <= 0:
        raise ValueError("max_lateness must be greater than zero")
    if trigger_seconds <= 0:
        raise ValueError("trigger_seconds must be greater than zero")

    settings = Settings.from_env()
    spark = create_spark_session(settings)
    queries = []
    try:
        for source in sources:
            stream = _validated_stream(spark, source, settings, max_lateness)
            query = (
                stream.writeStream.outputMode("append")
                .option("checkpointLocation", f"{checkpoint_dir}/{source.value}")
                .trigger(processingTime=f"{trigger_seconds} seconds")
                .foreachBatch(
                    lambda dataframe, batch_id, event_source=source: _process_batch(
                        dataframe, batch_id, event_source, settings
                    )
                )
                .start()
            )
            queries.append(query)
            if source is EventSource.SENSOR:
                queries.append(
                    _start_sensor_aggregation(
                        spark,
                        stream,
                        settings,
                        checkpoint_dir,
                        trigger_seconds,
                        max_lateness,
                    )
                )

        LOGGER.info("Started %d Kafka source stream(s)", len(sources))
        spark.streams.awaitAnyTermination()
    finally:
        for query in queries:
            if query.isActive:
                query.stop()
        spark.stop()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Validate FactoryIQ Kafka streams and write lake/quarantine outputs."
    )
    parser.add_argument(
        "--source",
        action="append",
        choices=[source.value for source in EventSource],
        help="Source to consume; repeat to select multiple (defaults to all sources).",
    )
    parser.add_argument("--max-lateness-minutes", type=int, default=5)
    parser.add_argument("--trigger-seconds", type=int, default=10)
    parser.add_argument("--checkpoint-dir", default=".local/spark-checkpoints")
    return parser


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = build_parser().parse_args()
    selected_sources = args.source or [source.value for source in EventSource]
    start_pipeline(
        [EventSource(source) for source in selected_sources],
        max_lateness=args.max_lateness_minutes,
        trigger_seconds=args.trigger_seconds,
        checkpoint_dir=args.checkpoint_dir,
    )


if __name__ == "__main__":
    main()
