"""Colonnes Bronze dans l'ordre officiel et règles de typage Silver."""
from pyspark.sql import types as T

TABLES = {
    "caract": ("Caract_2024.csv",
               "Num_Acc jour mois an hrmn lum dep com agg int atm col adr lat long",
               ("Num_Acc",)),
    "lieux": ("Lieux_2024.csv",
              "Num_Acc catr voie v1 v2 circ nbv vosp prof pr pr1 plan lartpc larrout surf infra situ vma",
              ()),
    "vehicules": ("Vehicules_2024.csv",
                  "Num_Acc id_vehicule num_veh senc catv obs obsm choc manv motor occutc",
                  ("Num_Acc", "id_vehicule")),
    "usagers": ("Usagers_2024.csv",
                "Num_Acc id_usager id_vehicule num_veh place catu grav sexe an_nais trajet secu1 secu2 secu3 locp actp etatp",
                ("Num_Acc", "id_usager")),
}
DOMAINS = {
    "caract": {"an": [2024], "lum": range(1, 6), "agg": [1, 2], "int": range(1, 10),
               "atm": range(1, 10), "col": range(1, 8), "jour": range(1, 32),
               "mois": range(1, 13)},
    "lieux": {"catr": [1, 2, 3, 4, 5, 6, 7, 9], "circ": range(1, 5),
              "vosp": range(4), "prof": range(1, 5), "plan": range(1, 5),
              "surf": range(1, 10), "infra": range(10), "situ": [0, 1, 2, 3, 4, 5, 6, 8]},
    "vehicules": {"senc": range(4),
                 "catv": [0, 1, 2, 3, 7, 10, 13, 14, 15, 16, 17, 20, 21,
                          *range(30, 44), 50, 60, 80, 99],
                 "obs": range(18), "obsm": [0, 1, 2, 4, 5, 6, 9],
                 "choc": range(10), "manv": range(27), "motor": range(7)},
    "usagers": {"place": range(1, 11), "catu": [1, 2, 3], "grav": [1, 2, 3, 4],
                "sexe": [1, 2], "trajet": [1, 2, 3, 4, 5, 9], "secu1": range(10),
                "secu2": range(10), "secu3": range(10), "locp": range(10),
                "etatp": [1, 2, 3]},
}
INTEGERS = {
    "lieux": {"v1", "nbv", "pr", "pr1", "vma"},
    "vehicules": {"occutc"},
    "usagers": {"an_nais"},
}
DECIMALS = {
    "caract": {"lat": (-90, 90), "long": (-180, 180)},
    "lieux": {"lartpc": (0, None), "larrout": (0, None)},
}
ZERO_MISSING = {
    "caract": {"jour", "mois", "an", "lum", "agg", "int", "atm", "col"},
    "lieux": {"catr", "circ", "prof", "plan", "surf", "nbv", "vma"},
    "usagers": {"place", "catu", "grav", "sexe", "trajet", "an_nais", "actp", "etatp"},
}


def raw_schema(table):
    return T.StructType([T.StructField(name, T.StringType())
                         for name in TABLES[table][1].split()])


def silver_type(table, name):
    if name in DOMAINS[table] or name in INTEGERS.get(table, ()):
        return "int"
    if name in DECIMALS.get(table, ()):
        return "double"
    return "string"
