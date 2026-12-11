"""Construit les quatre tables Silver et contrôle leurs relations."""
import json

from pyspark.sql import functions as F

from baac_schema import DECIMALS, DOMAINS, TABLES, ZERO_MISSING, raw_schema, silver_type


def read_bronze(spark, prefix, table):
    name = TABLES[table][0]
    return (spark.read.schema(raw_schema(table)).option("header", True)
            .option("enforceSchema", False).option("sep", ";").option("mode", "FAILFAST")
            .option("multiLine", True).csv(f"{prefix}/{name}"))


GROUPED_INTEGERS = {"pr", "pr1"}
GROUPED_INTEGER = r"^[0-9]{1,3}([ \u00a0\u202f][0-9]{3})+$"


def clean_column(table, name):
    token = F.trim(F.col(name))
    markers = ["", ".", "N/A", "-1"]
    if name in ZERO_MISSING.get(table, ()):
        markers.append("0")
    missing = token.isNull() | F.upper(token).isin(markers)
    kind = silver_type(table, name)
    value = token
    valid = F.lit(True)
    grouped = F.lit(False)
    if table == "lieux" and name in GROUPED_INTEGERS:
        grouped = F.coalesce(token.rlike(GROUPED_INTEGER), F.lit(False))
        value = F.when(grouped, F.regexp_replace(token, r"[ \u00a0\u202f]", "")).otherwise(token)
    if kind == "int":
        value = value.try_cast("int")
        if name in DOMAINS[table]:
            valid = value.isin(list(DOMAINS[table][name]))
        elif name == "an_nais":
            valid = value.between(1904, 2024)
        else:
            valid = value >= 0
    elif kind == "double":
        value = F.replace(token, F.lit(","), F.lit(".")).try_cast("double")
        lower, upper = DECIMALS[table][name]
        valid = (~F.isnan(value)) & (value >= lower)
        if upper is not None:
            valid = valid & (value <= upper)
        else:
            valid = valid & (value < float("inf"))
    elif name == "hrmn":
        valid = token.rlike(r"^([01][0-9]|2[0-3]):[0-5][0-9]$")
    elif name == "actp":
        value = F.upper(token)
        valid = value.isin("1", "2", "3", "4", "5", "6", "9", "A", "B")
    elif name == "dep":
        valid = token.rlike(r"^([0-9]{2,3}|2[AB])$")
    elif name == "com":
        valid = token.rlike(r"^([0-9]{5}|2[AB][0-9]{3})$")
    elif name == "Num_Acc":
        valid = token.rlike(r"^2024[0-9]{8}$")
    elif name in {"id_usager", "id_vehicule"}:
        valid = F.regexp_replace(token, r"[\s\u00a0\u202f]", "").rlike(r"^[0-9]+$")
    valid = F.coalesce(valid, F.lit(False))
    cleaned = F.when(~missing & valid, value).alias(name)
    return cleaned, missing, ~missing & ~valid, grouped & valid


def count_if(condition, name):
    return F.count(F.when(condition, 1)).alias(name)


def clean(raw, table):
    columns = []
    metrics = [F.count("*").alias("bronze_rows")]
    for name in raw.columns:
        column, missing, invalid, grouped = clean_column(table, name)
        columns.append(column)
        metrics.extend([count_if(missing, f"{name}_missing"), count_if(invalid, f"{name}_invalid")])
        if table == "lieux" and name in GROUPED_INTEGERS:
            metrics.append(count_if(grouped, f"{name}_grouping_spaces_removed"))
    audit = raw.agg(*metrics).first().asDict()
    records = raw.dropDuplicates().cache()
    audit["bronze_exact_duplicates_removed"] = audit["bronze_rows"] - records.count()
    cleaned = records.select(*columns)
    if table == "caract":
        date_text = F.format_string("%04d-%02d-%02d", "an", "mois", "jour")
        cleaned = cleaned.withColumn("date_accident", date_text.try_cast("date"))
    if table == "usagers":
        cleaned = cleaned.withColumn("age_approx", F.lit(2024) - F.col("an_nais"))
    cleaned = cleaned.cache()
    audit["silver_rows"] = cleaned.count()
    records.unpersist()
    if table == "caract":
        audit["dates_nulles"] = cleaned.filter(F.col("date_accident").isNull()).count()
    return cleaned, audit


def duplicate_groups(frame, keys):
    return frame.groupBy(*keys).count().filter("count > 1").count()


def audit_relations(tables):
    accidents = tables["caract"].select("Num_Acc")
    checks = {}
    for table, frame in tables.items():
        keys = TABLES[table][2]
        required = list(dict.fromkeys(["Num_Acc", *keys] +
                                      (["id_vehicule"] if table == "usagers" else [])))
        checks[f"{table}_missing_keys"] = frame.filter(
            F.coalesce(*(F.when(F.col(key).isNull(), True) for key in required), F.lit(False))
        ).count()
        if keys:
            checks[f"{table}_duplicate_keys"] = duplicate_groups(frame, keys)
        if table != "caract":
            checks[f"{table}_orphans"] = frame.join(accidents, "Num_Acc", "left_anti").count()
            checks[f"accidents_without_{table}"] = accidents.join(
                frame, "Num_Acc", "left_anti").count()
    vehicle_keys = ["Num_Acc", "id_vehicule"]
    checks["usagers_without_vehicule"] = tables["usagers"].join(
        tables["vehicules"], vehicle_keys, "left_anti").count()
    blocking = dict(checks)
    checks["vehicules_without_usager"] = tables["vehicules"].join(
        tables["usagers"], vehicle_keys, "left_anti").count()
    u = tables["usagers"].alias("u")
    v = tables["vehicules"].alias("v")
    checks["usagers_num_veh_differs"] = (u.join(v, vehicle_keys).filter(
        ~F.col("u.num_veh").eqNullSafe(F.col("v.num_veh"))).count())
    checks["accidents_with_multiple_lieux"] = duplicate_groups(tables["lieux"], ["Num_Acc"])
    checks["accidents_with_conflicting_catr"] = (tables["lieux"].groupBy("Num_Acc")
        .agg(F.countDistinct("catr").alias("categories")).filter("categories > 1").count())
    checks["vehicules_duplicate_num_veh"] = duplicate_groups(
        tables["vehicules"], ["Num_Acc", "num_veh"])
    return checks, {key: value for key, value in blocking.items() if value}


def build_silver(spark, paths):
    tables, audit = {}, {}
    try:
        for table in TABLES:
            tables[table], audit[table] = clean(read_bronze(spark, paths["bronze"], table), table)
        checks, blocking = audit_relations(tables)
        audit["relations"] = checks
        audit["blocking"] = blocking
        print(json.dumps(audit, ensure_ascii=False))
        (spark.range(1).select(F.lit(json.dumps(audit)).alias("value")).coalesce(1)
         .write.mode("overwrite").text(f"{paths['quality']}/silver"))
        if blocking:
            raise ValueError(f"Relations Silver invalides : {blocking}")
        for table, frame in tables.items():
            (frame.write.mode("overwrite").option("compression", "snappy")
             .parquet(f"{paths['silver']}/{table}"))
    finally:
        for frame in tables.values():
            frame.unpersist()
