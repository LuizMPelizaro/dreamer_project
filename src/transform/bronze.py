import itertools
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, explode, create_map, lit
from pyspark.sql.types import StructType
import json


def explode_timeseries_json(spark: SparkSession, json_path: str):
    """
    Reads and explodes nested JSON structures (such as AlphaVantage Time Series),
    converting dynamic timestamp keys inside structs into rows.

    This function is generic — it can handle arbitrary JSONs with nested
    struct fields whose keys represent timestamps or other dynamic identifiers.

    Args:
        spark (SparkSession): Active Spark session.
        json_path (str): Path to the JSON file (local or S3).

    Returns:
        DataFrame: A flattened DataFrame with metadata and timeseries columns exploded into rows.
    """

    # Load the JSON
    df = spark.read.option("multiline", True).json(json_path)

    # Identify metadata and timeseries fields automatically
    struct_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, StructType)]
    if len(struct_cols) < 2:
        raise ValueError("Expected at least two struct columns (metadata + timeseries).")

    meta_col = struct_cols[0]
    series_col = struct_cols[1]

    # Extract metadata fields safely (escape names with backticks)
    metadata_fields = [
        col(f"{meta_col}.`{c.name}`").alias(
            c.name.replace(".", "").replace(" ", "_").replace("(", "").replace(")", "").lower()
        )
        for c in df.schema[meta_col].dataType.fields
    ]

    # Convert struct (e.g. 'Time Series (5min)') into a map
    time_fields = df.schema[series_col].dataType.fields
    kv_pairs = list(itertools.chain.from_iterable(
        [(lit(f.name), col(f"{series_col}.`{f.name}`")) for f in time_fields]
    ))

    df_as_map = df.select(
        *metadata_fields,
        create_map(*kv_pairs).alias("timeseries")
    )

    # Explode map into (timestamp, values)
    df_exploded = df_as_map.select(
        *[c for c in df_as_map.columns if c != "timeseries"],
        explode(col("timeseries")).alias("timestamp", "values")
    )

    # Flatten the nested "values" struct (escape field names again)
    value_cols = [
        col(f"values.`{c.name}`").alias(c.name.split(". ")[-1].lower())
        for c in df_exploded.schema["values"].dataType.fields
    ]

    # Final flattened DataFrame
    df_final = df_exploded.select(
        "timestamp",
        *value_cols,
        *[c for c in df_as_map.columns if c != "timeseries"]
    )

    return df_final


def explode_timeseries_dict(spark: SparkSession, json_dict: dict):
    """
    Versão da função para trabalhar diretamente com um dicionário Python.
    """

    # Converte o dict para JSON string e cria um DataFrame a partir dela
    json_str = json.dumps(json_dict)
    df = spark.read.option("multiline", True).json(spark.sparkContext.parallelize([json_str]))

    # Identifica colunas do tipo struct
    struct_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, StructType)]
    if len(struct_cols) < 2:
        raise ValueError("Esperado pelo menos duas colunas struct (metadata + timeseries).")

    meta_col = struct_cols[0]
    series_col = struct_cols[1]

    # Extrai campos de metadados
    metadata_fields = [
        col(f"{meta_col}.`{c.name}`").alias(
            c.name.replace(".", "").replace(" ", "_").replace("(", "").replace(")", "").lower()
        )
        for c in df.schema[meta_col].dataType.fields
    ]

    # Converte série temporal em map
    time_fields = df.schema[series_col].dataType.fields
    kv_pairs = list(itertools.chain.from_iterable(
        [(lit(f.name), col(f"{series_col}.`{f.name}`")) for f in time_fields]
    ))

    df_as_map = df.select(
        *metadata_fields,
        create_map(*kv_pairs).alias("timeseries")
    )

    # Explode o map (timestamp, valores)
    df_exploded = df_as_map.select(
        *[c for c in df_as_map.columns if c != "timeseries"],
        explode(col("timeseries")).alias("timestamp", "values")
    )

    # Achata os valores
    value_cols = [
        col(f"values.`{c.name}`").alias(c.name.split(". ")[-1].lower())
        for c in df_exploded.schema["values"].dataType.fields
    ]

    df_final = df_exploded.select(
        "timestamp",
        *value_cols,
        *[c for c in df_as_map.columns if c != "timeseries"]
    )

    return df_final


