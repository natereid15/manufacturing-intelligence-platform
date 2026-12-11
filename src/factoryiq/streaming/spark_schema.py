"""Build Spark schemas from the versioned JSON Schema contracts."""

from __future__ import annotations

from factoryiq.contracts import EventSource, load_schema


def spark_schema(source: EventSource) -> object:
    """Convert the flat JSON Schema for a source into a nullable Spark StructType."""
    from pyspark.sql.types import (
        BooleanType,
        DoubleType,
        LongType,
        StringType,
        StructField,
        StructType,
    )

    spark_types = {
        "boolean": BooleanType,
        "integer": LongType,
        "number": DoubleType,
        "string": StringType,
    }
    properties = load_schema(source)["properties"]
    fields = []
    for name, definition in properties.items():
        json_type = definition["type"]
        allowed_types = json_type if isinstance(json_type, list) else [json_type]
        base_type = next(value for value in allowed_types if value != "null")
        fields.append(StructField(name, spark_types[base_type](), nullable=True))
    return StructType(fields)
