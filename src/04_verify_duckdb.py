"""Vérification indépendante : recalcule le Gold avec DuckDB depuis le Bronze
et le compare, modalité par modalité, au Parquet produit par Spark."""
import argparse
import json
import math
from collections import Counter
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
TABLES = {
    "caract": "Caract_2024.csv",
    "lieux": "Lieux_2024.csv",
    "vehicules": "Vehicules_2024.csv",
    "usagers": "Usagers_2024.csv",
}
KEY = ("unite", "dimension", "modalite")
METRICS = ("effectif", "gravite_connue", "gravite_inconnue", "graves", "population",
           "taux_gravite", "proportion_population", "faible_effectif",
           "indemnes", "tues", "hospitalises", "blesses_legers")
DIMENSIONS_ACCIDENT = ("meteo", "heure", "luminosite", "route", "agglomeration")
TOLERANCE = 1e-12


def rebuild(db, bronze):
    for table, filename in TABLES.items():
        csv = db.read_csv(str(bronze / filename), header=True, delimiter=";", all_varchar=True)
        csv.distinct().create_view(table, replace=True)
    query = Path(__file__).with_name("duckdb_gold.sql").read_text(encoding="utf-8-sig")
    return read_rows(db.execute(query))


def read_rows(cursor):
    columns = [field[0] for field in cursor.description]
    return [dict(zip(columns, row)) for row in cursor.fetchall()]


def keyed(rows):
    index = {tuple(row[field] for field in KEY): row for row in rows}
    if len(index) != len(rows):
        raise AssertionError("Modalités en double")
    return index


def check_row(row):
    n, connue, inconnue = row["effectif"], row["gravite_connue"], row["gravite_inconnue"]
    graves, population = row["graves"], row["population"]
    if not (0 <= graves <= connue <= n <= population) or inconnue != n - connue:
        raise AssertionError(f"Effectifs incohérents : {row}")
    if row["taux_gravite"] != (graves / connue if connue else None):
        raise AssertionError(f"Taux incohérent : {row}")
    if row["proportion_population"] != n / population:
        raise AssertionError(f"Proportion incohérente : {row}")
    if row["faible_effectif"] != (connue < 30):
        raise AssertionError(f"Indicateur de faible effectif incohérent : {row}")

    detail = [row["indemnes"], row["tues"], row["hospitalises"], row["blesses_legers"]]
    if row["unite"] == "usager":
        if sum(detail) != connue or row["tues"] + row["hospitalises"] != graves:
            raise AssertionError(f"Répartition des blessures incohérente : {row}")
    elif any(value is not None for value in detail):
        raise AssertionError(f"Détail par usager dans une ligne accident : {row}")


def check_invariants(rows):
    keyed(rows)
    effectifs, graves, connues = Counter(), Counter(), Counter()
    populations = {}
    for row in rows:
        check_row(row)
        if populations.setdefault(row["unite"], row["population"]) != row["population"]:
            raise AssertionError(f"Population différente pour {row['unite']}")
        effectifs[row["dimension"]] += row["effectif"]
        graves[row["dimension"]] += row["graves"]
        connues[row["dimension"]] += row["gravite_connue"]

    # chaque accident apparaît une seule fois dans chaque dimension accident
    for dimension in DIMENSIONS_ACCIDENT:
        if (effectifs[dimension] != populations.get("accident")
                or graves[dimension] != graves["meteo"]
                or connues[dimension] != connues["meteo"]):
            raise AssertionError(f"Ventilation incomplète : {dimension}")
    if effectifs["age"] != populations.get("usager"):
        raise AssertionError("Tous les usagers ne sont pas dans une tranche d'âge")
    # un accident peut compter dans plusieurs catégories de véhicules, jamais dans aucune
    if effectifs["vehicule"] < effectifs["meteo"]:
        raise AssertionError("Accidents absents de la ventilation par véhicule")


def same_value(left, right):
    if isinstance(left, float) and right is not None:
        return math.isclose(left, right, rel_tol=0, abs_tol=TOLERANCE)
    return left == right


def compare(duck, spark):
    duck, spark = keyed(duck), keyed(spark)
    if duck.keys() != spark.keys():
        raise AssertionError(f"Modalités différentes : {duck.keys() ^ spark.keys()}")
    for key, row in duck.items():
        for metric in METRICS:
            if not same_value(row[metric], spark[key][metric]):
                raise AssertionError(
                    f"{key} / {metric} : DuckDB={row[metric]}, Spark={spark[key][metric]}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bronze", type=Path, default=ROOT / "data/bronze")
    parser.add_argument("--gold", type=Path, default=ROOT / "data/gold/gravite")
    parser.add_argument("--output", type=Path, default=ROOT / "data/quality")
    parser.add_argument("--duck-only", action="store_true",
                        help="recalcule sans comparer au Gold Spark")
    args = parser.parse_args()

    with duckdb.connect() as db:
        duck = rebuild(db, args.bronze)
        check_invariants(duck)
        if not args.duck_only:
            parquet = str(args.gold / "*.parquet")
            spark = read_rows(db.execute("SELECT * FROM read_parquet(?)", [parquet]))
            check_invariants(spark)
            compare(duck, spark)

    args.output.mkdir(parents=True, exist_ok=True)
    rows = sorted(duck, key=lambda row: tuple(row[field] for field in KEY))
    (args.output / "duckdb_indicateurs.json").write_text(
        json.dumps(rows, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    verification = {
        "modalites": len(duck),
        "invariants": "valides",
        "comparaison_spark": "non exécutée" if args.duck_only else "accord",
        "metriques_comparees": [] if args.duck_only else list(METRICS),
        "tolerance_absolue_taux": TOLERANCE,
    }
    (args.output / "verification.json").write_text(
        json.dumps(verification, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    message = f"{len(duck)} modalités, invariants validés."
    if not args.duck_only:
        message += f" DuckDB et Spark SQL concordent sur les {len(METRICS)} métriques."
    print(message)


if __name__ == "__main__":
    main()
