import argparse
import hashlib
import json
from datetime import datetime
from pathlib import Path

import pandas as pd


def compute_sha256(file_path):
    """
    Calcule le hash SHA256 d’un fichier
    """
    hasher = hashlib.sha256()
    with open(file_path, "rb") as f:
        while True:
            chunk = f.read(65536)
            if not chunk:
                break
            hasher.update(chunk)
    return hasher.hexdigest()


def guess_column_type(series):
    """
    Devine le type logique d’une colonne pandas
    """
    dtype = pd.api.types.infer_dtype(series, skipna=True)

    if dtype.startswith("int"):
        return "integer"
    if dtype.startswith("float"):
        return "float"
    if dtype.startswith("datetime"):
        return "datetime"
    if dtype in ("boolean", "bool"):
        return "boolean"
    if dtype in ("string", "unicode"):
        return "string"
    if dtype == "categorical":
        return "categorical"
    return "unknown"


def analyze_csv(csv_path, sample_rows=None):
    """
    Analyse un CSV :
    - nombre de lignes
    - schéma des colonnes
    - hash du fichier
    """
    if sample_rows:
        df = pd.read_csv(csv_path, nrows=sample_rows)
    else:
        df = pd.read_csv(csv_path)

    columns_info = []
    for col in df.columns:
        col_data = df[col]
        columns_info.append({
            "name": col,
            "type": guess_column_type(col_data),
            "null_count": int(col_data.isna().sum()),
            "unique_count": int(col_data.nunique(dropna=True))
        })

    # compter les lignes sans charger tout le fichier
    with open(csv_path, "r", encoding="utf-8", errors="ignore") as f:
        row_count = sum(1 for _ in f) - 1

    stats = csv_path.stat()

    return {
        "file_name": csv_path.name,
        "path": str(csv_path),
        "rows": max(row_count, 0),
        "columns": columns_info,
        "sha256": compute_sha256(csv_path),
        "last_modified": datetime.fromtimestamp(stats.st_mtime).isoformat()
    }


def build_registry(directories, output_path, sample_rows=None):
    """
    Parcourt des dossiers et génère un registry JSON
    """
    files_info = []

    for directory in directories:
        dir_path = Path(directory)
        if not dir_path.exists():
            continue

        for csv_file in dir_path.glob("*.csv"):
            try:
                info = analyze_csv(csv_file, sample_rows)
                files_info.append(info)
            except Exception as e:
                print(f"Erreur sur {csv_file}: {e}")

    registry = {
        "generated_at": datetime.utcnow().isoformat(),
        "scanned_directories": directories,
        "files": files_info
    }

    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(registry, f, indent=2, ensure_ascii=False)

    print(f"Registry généré : {output_path}")


def main():
    parser = argparse.ArgumentParser(description="Génère un registry simple pour des fichiers CSV")
    parser.add_argument(
        "--dirs",
        nargs="+",
        default=["data/sources", "data/silver", "data/gold"],
        help="Dossiers à analyser"
    )
    parser.add_argument(
        "--out",
        default="data/registry.json",
        help="Chemin du fichier registry"
    )
    parser.add_argument(
        "--sample-rows",
        type=int,
        default=1000,
        help="Nombre de lignes utilisées pour deviner le schéma (0 = tout)"
    )

    args = parser.parse_args()
    sample_rows = None if args.sample_rows == 0 else args.sample_rows

    build_registry(args.dirs, args.out, sample_rows)


if __name__ == "__main__":
    main()
