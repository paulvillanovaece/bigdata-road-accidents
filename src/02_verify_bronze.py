"""Vérifie les relations dans le Bronze avec SQLite, indépendamment de la préparation."""
import csv
import json
import sqlite3
from contextlib import closing
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TABLES = {
    "caract": ("Caract_2024.csv", ("Num_Acc",)),
    "lieux": ("Lieux_2024.csv", ("Num_Acc", "catr")),
    "vehicules": ("Vehicules_2024.csv", ("Num_Acc", "id_vehicule")),
    "usagers": ("Usagers_2024.csv", ("Num_Acc", "id_usager", "id_vehicule")),
}


def load_tables(db):
    for table, (filename, columns) in TABLES.items():
        fields = ", ".join(f"{column} TEXT NOT NULL" for column in columns)
        placeholders = ", ".join("?" for _ in columns)
        db.execute(f"CREATE TABLE {table} ({fields})")
        with (ROOT / "data/bronze" / filename).open(encoding="utf-8", newline="") as stream:
            rows = csv.DictReader(stream, delimiter=";")
            db.executemany(f"INSERT INTO {table} VALUES ({placeholders})",
                           (tuple(row[column] for column in columns) for row in rows))


def verify(db):
    result = {}
    for table in TABLES:
        result[f"{table}_rows"] = db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
        if table != "caract":
            missing = db.execute(f"""
                SELECT COUNT(*) FROM {table} t
                WHERE NOT EXISTS (SELECT 1 FROM caract c WHERE c.Num_Acc = t.Num_Acc)
            """).fetchone()[0]
            result[f"{table}_orphans"] = missing
            if missing:
                raise ValueError(f"{table} : {missing} lignes sans accident")
    result["accidents"] = db.execute("SELECT COUNT(DISTINCT Num_Acc) FROM caract").fetchone()[0]
    if result["accidents"] != result["caract_rows"]:
        raise ValueError("Num_Acc non unique dans les caractéristiques")
    for table in ("lieux", "vehicules", "usagers"):
        covered = db.execute(f"SELECT COUNT(DISTINCT Num_Acc) FROM {table}").fetchone()[0]
        if covered != result["accidents"]:
            raise ValueError(f"{table} : couverture des accidents incomplète")
    for table, key in (("vehicules", "id_vehicule"), ("usagers", "id_usager")):
        duplicates = db.execute(f"""
            SELECT 1 FROM {table} GROUP BY Num_Acc, {key} HAVING COUNT(*) > 1 LIMIT 1
        """).fetchone()
        if duplicates:
            raise ValueError(f"{table} : clé composite non unique")
    result["user_vehicle_orphans"] = db.execute("""
        SELECT COUNT(*) FROM usagers u
        WHERE NOT EXISTS (
            SELECT 1 FROM vehicules v
            WHERE v.Num_Acc = u.Num_Acc AND v.id_vehicule = u.id_vehicule
        )
    """).fetchone()[0]
    if result["user_vehicle_orphans"]:
        raise ValueError("Des usagers referencent un vehicule absent")
    result["users_joined_to_vehicles"] = db.execute("""
        SELECT COUNT(*) FROM usagers JOIN vehicules USING (Num_Acc, id_vehicule)
    """).fetchone()[0]
    if result["users_joined_to_vehicles"] != result["usagers_rows"]:
        raise ValueError("La jointure véhicule-usager ne conserve pas l'effectif")
    result["accident_location_join_rows"] = db.execute("""
        SELECT COUNT(*) FROM caract JOIN lieux USING (Num_Acc)
    """).fetchone()[0]
    result["accidents_with_multiple_road_categories"] = db.execute("""
        SELECT COUNT(*) FROM (
            SELECT Num_Acc FROM lieux GROUP BY Num_Acc HAVING COUNT(DISTINCT catr) > 1
        )
    """).fetchone()[0]
    return result


if __name__ == "__main__":
    with closing(sqlite3.connect(":memory:")) as connection:
        connection.execute("PRAGMA automatic_index = ON")
        load_tables(connection)
        connection.execute("CREATE UNIQUE INDEX caract_key ON caract (Num_Acc)")
        connection.execute("CREATE INDEX vehicules_key ON vehicules (Num_Acc, id_vehicule)")
        print(json.dumps(verify(connection), indent=2))
