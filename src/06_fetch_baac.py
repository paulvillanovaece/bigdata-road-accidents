"""Télécharge et vérifie les sources figées ou contrôle le Bronze de référence."""
import argparse
import hashlib
import json
import shutil
from datetime import datetime
from pathlib import Path
from tempfile import NamedTemporaryFile
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[1]
MANIFEST = ROOT / "data/BAAC_2024_manifest.json"


def verify(path, expected):
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    if digest != expected["sha256"] or path.stat().st_size != expected["bytes"]:
        raise ValueError(f"{path.name} : empreinte ou taille différente du manifeste")


def fetch(directory, files):
    directory.mkdir(parents=True, exist_ok=True)
    for name, metadata in files.items():
        path = directory / name
        if path.exists():
            verify(path, metadata)
        else:
            print(f"Téléchargement de {name}", flush=True)
            with NamedTemporaryFile(dir=directory, suffix=".part", delete=False) as stream:
                temp = Path(stream.name)
            try:
                with urlopen(metadata["url"], timeout=90) as response, temp.open("wb") as stream:
                    shutil.copyfileobj(response, stream)
                verify(temp, metadata)
                temp.replace(path)
                receipt = {"url": metadata["url"], "sha256": metadata["sha256"],
                           "downloaded_at": datetime.now().astimezone().isoformat()}
                path.with_suffix(".csv.json").write_text(json.dumps(receipt), encoding="utf-8")
            finally:
                temp.unlink(missing_ok=True)
        print(f"{name} : SHA-256 conforme")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("layer", choices=("source", "bronze"))
    parser.add_argument("--directory", type=Path)
    args = parser.parse_args()
    manifest = json.loads(MANIFEST.read_text(encoding="utf-8"))
    directory = args.directory or ROOT / "data" / args.layer
    if args.layer == "source":
        fetch(directory, manifest["source"])
    else:
        for name, metadata in manifest["bronze"].items():
            verify(directory / name, metadata)
            print(f"{name} : SHA-256 conforme")


if __name__ == "__main__":
    main()
