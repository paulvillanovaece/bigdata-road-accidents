"""Prépare le Bronze BAAC 2024 et mesure la qualité des quatre tables."""
import csv
import hashlib
import io
import json
import random
from collections import Counter
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "data/source"
OUTPUT = ROOT / "data/bronze"
FILES = ("Caract_2024.csv", "Lieux_2024.csv", "Vehicules_2024.csv", "Usagers_2024.csv")
KEYS = ((0,), (0,), (0, 1), (0, 1))
SEED = 42
MIN_BYTES, MAX_BYTES = 1_000_000, 5_000_000
TARGET = 7000
DOMAINS = {
    FILES[0]: {"an": [2024], "lum": range(1, 6), "atm": range(1, 10)},
    FILES[1]: {"catr": [1, 2, 3, 4, 5, 6, 7, 9]},
    FILES[3]: {"grav": range(1, 5)},
}


def read_table(path, required_prefix, blank_lines=None):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.reader(stream, delimiter=";", strict=True)
        header = next(reader, [])
        if header[:len(required_prefix)] != required_prefix or len(set(header)) != len(header):
            raise ValueError(f"{path.name} : en-tête inattendu {header!r}")
        rows = []
        for row in reader:
            if not row:
                if blank_lines is not None:
                    blank_lines.append(reader.line_num)
                continue
            if len(row) != len(header):
                raise ValueError(f"{path.name} : largeur incorrecte, ligne {reader.line_num}")
            rows.append(tuple(row))
        return header, rows


def file_info(path, rows):
    return {"bytes": path.stat().st_size, "rows": len(rows),
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}


def missing(value):
    return value.strip() in {"", "N/A", "-1"}


def key_stats(rows, indices):
    counts = Counter(tuple(row[i] for i in indices) for row in rows
                     if not any(missing(row[i]) for i in indices))
    return counts, {
        "missing_key_rows": len(rows) - sum(counts.values()),
        "duplicate_keys": sum(count > 1 for count in counts.values()),
        "excess_duplicate_rows": sum(count - 1 for count in counts.values()),
    }


def diagnose(tables):
    accident_ids = {row[0] for row in tables[0][1] if not missing(row[0])}
    vehicles = {(row[0], row[1]): row[2] for row in tables[2][1]
                if not missing(row[0]) and not missing(row[1])}
    report = {}
    for index, (name, (header, rows)) in enumerate(zip(FILES, tables)):
        keys = (0, header.index("id_usager")) if index == 3 else KEYS[index]
        _, stats = key_stats(rows, keys)
        stats["key_columns"] = [header[i] for i in keys]
        stats["exact_duplicate_rows"] = len(rows) - len(set(rows))
        stats["orphans_against_caract_rows"] = sum(
            not missing(row[0]) and row[0] not in accident_ids for row in rows)
        stats["accidents_without_rows"] = len(accident_ids - {row[0] for row in rows})
        stats["missing_markers"] = {}
        for column, values in zip(header, zip(*rows)):
            counts = Counter(value.strip() or "<vide>" for value in values if missing(value))
            if counts:
                stats["missing_markers"][column] = dict(counts)
        stats["codes_outside_domain"] = {}
        for column, allowed in DOMAINS.get(name, {}).items():
            allowed = {str(code) for code in allowed}
            values = (row[header.index(column)].strip() for row in rows)
            stats["codes_outside_domain"][column] = dict(Counter(
                value for value in values if not missing(value) and value not in allowed))
        if index == 2:
            _, stats["accident_num_veh"] = key_stats(rows, (0, 2))
        if index == 3:
            pairs = [(row[0], row[2]) for row in rows]
            stats["missing_vehicle_key_rows"] = sum(any(map(missing, pair)) for pair in pairs)
            stats["orphans_against_vehicle_rows"] = sum(
                pair not in vehicles and not any(map(missing, pair)) for pair in pairs)
            stats["different_num_veh_rows"] = sum(
                pair in vehicles and row[3] != vehicles[pair]
                for row, pair in zip(rows, pairs))
        report[name] = stats
    return report


def csv_writer(stream):
    return csv.writer(stream, delimiter=";", quoting=csv.QUOTE_ALL, lineterminator="\n")


def select_ids(tables):
    ids = sorted({row[0] for row in tables[0][1] if not missing(row[0])})
    random.Random(SEED).shuffle(ids)
    sizes = Counter()
    header_size = 0
    buffer = io.StringIO(newline="")
    writer = csv_writer(buffer)
    for header, rows in tables:
        header_size += len(writer_row(writer, buffer, header))
        for row in rows:
            sizes[row[0]] += len(writer_row(writer, buffer, row))
    total = header_size
    choices = []
    for count, accident in enumerate(ids, 1):
        total += sizes[accident]
        if total > MAX_BYTES:
            break
        if total >= MIN_BYTES:
            choices.append((count, total))
    if not choices:
        raise ValueError("Aucun préfixe du tirage ne respecte la taille demandée.")
    count, total = min(choices, key=lambda choice: abs(choice[0] - TARGET))
    return set(ids[:count]), total


def writer_row(writer, buffer, row):
    buffer.seek(0)
    buffer.truncate()
    writer.writerow(row)
    return buffer.getvalue().encode("utf-8")


def main():
    prefixes = (["Num_Acc"], ["Num_Acc"], ["Num_Acc", "id_vehicule", "num_veh"],
                ["Num_Acc", "id_usager", "id_vehicule", "num_veh"])
    blank_lines = {name: [] for name in FILES}
    tables = [read_table(SOURCE / name, prefix, blank_lines[name])
              for name, prefix in zip(FILES, prefixes)]
    selected, expected_bytes = select_ids(tables)
    bronze = [(header, [row for row in rows if row[0] in selected])
              for header, rows in tables]
    source_info = {}
    for name, (header, rows) in zip(FILES, tables):
        path = SOURCE / name
        info = file_info(path, rows)
        info["columns"] = header
        info["blank_csv_records_at_lines"] = blank_lines[name]
        receipt = path.with_suffix(".csv.json")
        if receipt.is_file():
            provenance = json.loads(receipt.read_text(encoding="utf-8-sig"))
            if provenance["sha256"] != info["sha256"]:
                raise ValueError(f"{name} : empreinte différente du reçu de téléchargement")
            info.update(provenance)
        source_info[name] = info

    OUTPUT.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=OUTPUT.parent) as temp:
        staging = Path(temp)
        output_info = {}
        for name, (header, rows) in zip(FILES, bronze):
            path = staging / name
            with path.open("w", encoding="utf-8", newline="") as stream:
                writer = csv_writer(stream)
                writer.writerow(header)
                writer.writerows(rows)
            actual_header, actual_rows = read_table(path, header)
            if actual_header != header or actual_rows != rows:
                raise ValueError(f"{name} : le CSV produit modifie les valeurs")
            output_info[name] = file_info(path, actual_rows)

        total = sum(info["bytes"] for info in output_info.values())
        if total != expected_bytes or not MIN_BYTES <= total <= MAX_BYTES:
            raise ValueError(f"Taille Bronze inattendue : {total} octets")
        summary = {
            "prepared_at": datetime.now().astimezone().isoformat(),
            "seed": SEED, "target_accidents": TARGET, "accidents": len(selected),
            "bronze_total_bytes": total,
            "source": source_info, "bronze": output_info,
            "source_quality": diagnose(tables), "bronze_quality": diagnose(bronze),
        }
        report = staging / "preparation_summary.json"
        report.write_text(json.dumps(summary, indent=2, ensure_ascii=False) + "\n",
                          encoding="utf-8")
        for name in FILES:
            (staging / name).replace(OUTPUT / name)
        report.replace(OUTPUT.parent / report.name)
    print(f"{len(selected)} accidents, {total} octets. Diagnostic : data/preparation_summary.json")


if __name__ == "__main__":
    main()

