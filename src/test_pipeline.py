"""Tests : Bronze inchangé et cas limites des deux calculs Gold (DuckDB et Spark SQL)."""
import hashlib
import importlib.util
import os
import shutil
import unittest
import warnings
from importlib import import_module

import duckdb

verify = import_module("04_verify_duckdb")

BRONZE_SHA256 = {
    "Caract_2024.csv": "52af1569e1cf20107c95dc9d261bf3453651d534e8364928d2b827d4d3b9caf1",
    "Lieux_2024.csv": "6c925e2dd9f64de5e216c6ae8bc0b9780be2f1e9bd6bddd3380c28e1c684bf3a",
    "Vehicules_2024.csv": "d35f74eb68d8a67332fbaaa89bf08b6c0125dfbf6a72862a40db5886469fa3f6",
    "Usagers_2024.csv": "4520c384718b92197f085f17044f42fc496013bc0c4f751b9d6d721264705c2e",
}

# On fabrique un petit jeu avec les cas qu'on ne trouve pas dans l'échantillon réel :
# l'accident A a deux catégories de route, deux véhicules de même catégorie et un usager
# de gravité inconnue, l'accident B a une heure invalide et une gravité inconnue.
TOY_BRONZE = """
CREATE TABLE caract (Num_Acc TEXT, atm TEXT, hrmn TEXT, lum TEXT, agg TEXT);
INSERT INTO caract VALUES ('A','1','12:00','1','2'), ('B','1','99:00','1','2');
CREATE TABLE lieux (Num_Acc TEXT, catr TEXT);
INSERT INTO lieux VALUES ('A','1'), ('A','1'), ('A','2'), ('B','3');
CREATE TABLE vehicules (Num_Acc TEXT, catv TEXT);
INSERT INTO vehicules VALUES ('A','7'), ('A','7'), ('A','1'), ('B','7');
CREATE TABLE usagers (Num_Acc TEXT, id_usager TEXT, grav TEXT, an_nais TEXT);
INSERT INTO usagers VALUES ('A','1','2','1990'), ('A','2','',''),
                           ('B','3','4','2006'), ('B','4','-1','2025');
"""

# Les mêmes données telles que notre Silver les produit : codes typés, valeurs invalides à NULL.
TOY_SILVER = {
    "caract": ("Num_Acc STRING, atm INT, hrmn STRING, lum INT, agg INT",
               [("A", 1, "12:00", 1, 2), ("B", 1, None, 1, 2)]),
    "lieux": ("Num_Acc STRING, catr INT", [("A", 1), ("A", 2), ("B", 3)]),
    "vehicules": ("Num_Acc STRING, catv INT", [("A", 7), ("A", 7), ("A", 1), ("B", 7)]),
    "usagers": ("Num_Acc STRING, grav INT, age_approx INT",
                [("A", 2, 34), ("A", None, None), ("B", 4, 18), ("B", None, None)]),
}


def duckdb_toy_result():
    with duckdb.connect() as db:
        db.execute(TOY_BRONZE)
        query = (verify.ROOT / "src/duckdb_gold.sql").read_text(encoding="utf-8-sig")
        return verify.read_rows(db.execute(query))


def spark_available():
    java = os.getenv("JAVA_HOME") or shutil.which("java")
    return importlib.util.find_spec("pyspark") is not None and java is not None


class BronzeTests(unittest.TestCase):
    def test_bronze_is_unchanged(self):
        for name, digest in BRONZE_SHA256.items():
            with self.subTest(file=name):
                path = verify.ROOT / "data/bronze" / name
                self.assertEqual(hashlib.sha256(path.read_bytes()).hexdigest(), digest)


class DuckDBGoldTests(unittest.TestCase):
    def test_multiple_roads_vehicles_and_unknown_severity(self):
        data = duckdb_toy_result()
        verify.check_invariants(data)
        rows = verify.keyed(data)
        weather = rows["accident", "meteo", "1"]
        self.assertEqual((weather["effectif"], weather["graves"], weather["gravite_inconnue"]),
                         (2, 1, 1))
        self.assertEqual(rows["accident", "route", "multiple"]["effectif"], 1)
        self.assertEqual(rows["accident", "vehicule", "7"]["effectif"], 2)
        self.assertEqual(rows["accident", "vehicule", "1"]["effectif"], 1)
        self.assertIsNone(rows["accident", "heure", "inconnu"]["taux_gravite"])
        self.assertEqual(rows["usager", "age", "inconnu"]["gravite_inconnue"], 2)


@unittest.skipUnless(spark_available(), "PySpark ou Java absent")
class SparkGoldTests(unittest.TestCase):
    def test_spark_sql_matches_duckdb_on_edge_cases(self):
        from baac_config import session

        warnings.simplefilter("ignore", ResourceWarning)
        os.environ.setdefault("BAAC_MASTER", "local[1]")
        spark = session("BAAC tests", {})
        try:
            for table, (schema, rows) in TOY_SILVER.items():
                spark.createDataFrame(rows, schema).createOrReplaceTempView(table)
            query = (verify.ROOT / "src/gold.sql").read_text(encoding="utf-8-sig")
            result = [row.asDict() for row in spark.sql(query).collect()]
        finally:
            spark.stop()
        verify.check_invariants(result)
        verify.compare(duckdb_toy_result(), result)


if __name__ == "__main__":
    unittest.main()
