"""Configuration de stockage et de session Spark."""
import os
from pathlib import Path

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]
LAYERS = ("bronze", "silver", "gold", "quality")


def local_spark_path(path):
    resolved = path.resolve().as_posix()
    return "file://" + (resolved if resolved.startswith("/") else "/" + resolved)


def storage():
    paths = {}
    for layer in LAYERS:
        value = os.getenv(f"BAAC_{layer.upper()}") or str(ROOT / "data" / layer)
        if value.startswith("s3a://"):
            paths[layer] = value.rstrip("/")
        elif "://" in value:
            raise ValueError(f"{layer}: utiliser un chemin local ou s3a://")
        else:
            local = Path(value)
            paths[layer] = local_spark_path(ROOT / local)
    for name, path in paths.items():
        for other, candidate in paths.items():
            if name != other and (path == candidate or path.startswith(candidate + "/")):
                raise ValueError(f"Chemins superposés : {name}, {other}")
        for protected in ("bronze", "source"):
            reserved = local_spark_path(ROOT / "data" / protected)
            if name != "bronze" and (path == reserved or path.startswith(reserved + "/")
                                     or reserved.startswith(path + "/")):
                raise ValueError(f"Chemin de sortie protégé : {name}")
    return paths


def session(name, paths):
    builder = SparkSession.builder.appName(name)
    master = os.getenv("BAAC_MASTER")
    if master:
        builder = builder.master(master)
    elif not os.getenv("SPARK_ENV_LOADED") and not os.getenv("BAAC_ONYXIA"):
        builder = builder.master("local[2]")
    builder = (builder.config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", os.getenv("BAAC_SHUFFLE_PARTITIONS", "4"))
               .config("spark.ui.showConsoleProgress", "false"))
    if any(path.startswith("s3a://") for path in paths.values()):
        endpoint = os.getenv("BAAC_S3_ENDPOINT")
        if endpoint:
            builder = (builder.config("spark.hadoop.fs.s3a.endpoint", endpoint)
                       .config("spark.hadoop.fs.s3a.path.style.access", "true"))
        region = os.getenv("AWS_DEFAULT_REGION") or os.getenv("AWS_REGION")
        if region:
            builder = builder.config("spark.hadoop.fs.s3a.endpoint.region", region)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
