"""Benchmark : même agrégation des usagers sur CSV et sur Parquet, avec DuckDB et Spark SQL.
Un seul thread par moteur, un échauffement puis plusieurs mesures, sans cache de DataFrame."""
import argparse
import json
import os
import platform
from pathlib import Path
from statistics import median
from time import perf_counter

import duckdb

ROOT = Path(__file__).resolve().parents[1]

QUERY = """
SELECT try_cast(grav AS INTEGER) AS code_gravite,
       count(*) AS effectif,
       sum(CASE WHEN try_cast(grav AS INTEGER) IN (2, 3) THEN 1 ELSE 0 END) AS graves
FROM usagers
GROUP BY try_cast(grav AS INTEGER)
ORDER BY code_gravite NULLS FIRST
"""


def measure(run, repeats, expected):
    if run() != expected:
        raise AssertionError("Résultat différent pendant l'échauffement")
    times = []
    for _ in range(repeats):
        start = perf_counter()
        result = run()
        times.append(perf_counter() - start)
        if result != expected:
            raise AssertionError("Résultat différent pendant la mesure")
    return {"mesures_s": times, "mediane_s": median(times)}


def duckdb_query(db, fmt, csv_path, parquet_path):
    if fmt == "csv":
        relation = db.read_csv(str(csv_path), header=True, delimiter=";", all_varchar=True)
    else:
        relation = db.read_parquet(str(parquet_path))
    relation.create_view("usagers", replace=True)
    return db.execute(QUERY).fetchall()


def spark_query(spark, fmt, csv_path, parquet_path):
    from baac_config import local_spark_path
    from baac_silver import read_bronze

    if fmt == "csv":
        frame = read_bronze(spark, local_spark_path(csv_path.parent), "usagers")
    else:
        frame = spark.read.parquet(local_spark_path(parquet_path))
    frame.createOrReplaceTempView("usagers")
    return [tuple(row) for row in spark.sql(QUERY).collect()]


def print_summary(report):
    print(f"DuckDB {report['duckdb']} | Spark {report['spark'] or '-'} | "
          f"Python {report['python']} | {report['processeurs_logiques']} processeurs logiques")
    for name, result in report["temps"].items():
        times = [t * 1000 for t in result["mesures_s"]]
        print(f"{name:<16} médiane {result['mediane_s'] * 1000:8.1f} ms "
              f"(min {min(times):.1f}, max {max(times):.1f})")
    csv_size, parquet_size = report["octets_csv"], report["octets_parquet_snappy"]
    print(f"CSV {csv_size} octets, Parquet Snappy {parquet_size} octets "
          f"({100 * (1 - parquet_size / csv_size):.1f} % de moins)")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--bronze", type=Path, default=ROOT / "data/bronze")
    parser.add_argument("--output", type=Path, default=ROOT / "data/benchmark")
    parser.add_argument("--duck-only", action="store_true", help="ne lance pas Spark")
    args = parser.parse_args()
    if args.repeats < 1:
        parser.error("--repeats doit être au moins 1")

    csv_path = args.bronze / "Usagers_2024.csv"
    parquet_path = args.output / "usagers_bruts.parquet"
    args.output.mkdir(parents=True, exist_ok=True)
    temps = {}

    with duckdb.connect(config={"threads": 1}) as db:
        csv = db.read_csv(str(csv_path), header=True, delimiter=";", all_varchar=True)
        csv.write_parquet(str(parquet_path), compression="snappy")
        csv.create_view("usagers")
        expected = db.execute(QUERY).fetchall()
        for fmt in ("csv", "parquet"):
            temps[f"duckdb_{fmt}"] = measure(
                lambda fmt=fmt: duckdb_query(db, fmt, csv_path, parquet_path),
                args.repeats, expected)

    spark_version = None
    if not args.duck_only:
        from baac_config import session

        os.environ["BAAC_MASTER"] = "local[1]"
        spark = session("BAAC benchmark", {})
        try:
            spark_version = spark.version
            for fmt in ("csv", "parquet"):
                temps[f"spark_{fmt}"] = measure(
                    lambda fmt=fmt: spark_query(spark, fmt, csv_path, parquet_path),
                    args.repeats, expected)
        finally:
            spark.stop()

    report = {
        "plateforme": platform.platform(),
        "processeur": platform.processor(),
        "processeurs_logiques": os.cpu_count(),
        "python": platform.python_version(),
        "duckdb": duckdb.__version__,
        "spark": spark_version,
        "threads_par_moteur": 1,
        "echauffements": 1,
        "repetitions": args.repeats,
        "octets_csv": csv_path.stat().st_size,
        "octets_parquet_snappy": parquet_path.stat().st_size,
        "resultat_par_code_gravite": expected,
        "temps": temps,
    }
    output = args.output / "mesures.json"
    output.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print_summary(report)
    print(f"Détail des mesures : {output}")


if __name__ == "__main__":
    main()
