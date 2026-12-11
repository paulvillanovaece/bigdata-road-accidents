"""Point d'entrée Silver et Gold, exécutable avec Python ou spark-submit."""
import argparse
from pathlib import Path

from baac_config import session, storage
from baac_schema import TABLES
from baac_silver import build_silver


def build_gold(spark, paths):
    for table in TABLES:
        spark.read.parquet(f"{paths['silver']}/{table}").createOrReplaceTempView(table)
    query = Path(__file__).with_name("gold.sql").read_text(encoding="utf-8-sig")
    result = spark.sql(query).cache()
    try:
        if result.filter("graves > gravite_connue OR gravite_connue + gravite_inconnue <> effectif").count():
            raise ValueError("Dénominateurs Gold incohérents")
        (result.write.mode("overwrite").option("compression", "snappy")
         .parquet(f"{paths['gold']}/gravite"))
        print("Spark SQL Gold : indicateurs Parquet enregistrés.", flush=True)
    finally:
        result.unpersist()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stage", choices=("silver", "gold", "all"), default="all")
    args = parser.parse_args()
    paths = storage()
    spark = session("BAAC2024 Gr05", paths)
    try:
        if args.stage in {"silver", "all"}:
            build_silver(spark, paths)
        if args.stage in {"gold", "all"}:
            build_gold(spark, paths)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
