import json
from pathlib import Path
import logging
from io import BytesIO
import sqlite3

import pandas as pd

from config import (
    SQLITE_DB_PATH,
    BUCKET_GOLD,
    BUCKET_SILVER,
    get_minio_client,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

def log_error(message: str):
    logging.error(message)


def _read_silver(path_or_name: str, bucket: str = BUCKET_SILVER) -> pd.DataFrame:
    try:
        p = Path(path_or_name)
        if p.exists():
            return pd.read_csv(p)

        client = get_minio_client()
        response = client.get_object(bucket, path_or_name)
        data = response.read()
        response.close()
        response.release_conn()
        return pd.read_csv(BytesIO(data))

    except Exception as e:
        log_error(f"Erreur lecture silver {path_or_name}: {e}")
        return pd.DataFrame()


def build_dimensions(clients_df: pd.DataFrame) -> pd.DataFrame:
    try:
        df = clients_df.copy()
        if "client_id" in df.columns:
            df["client_id"] = pd.to_numeric(df["client_id"], errors="coerce")
            df = df.dropna(subset=["client_id"])
            df["client_id"] = df["client_id"].astype(int)
            df = df.drop_duplicates(subset=["client_id"])
        return df.reset_index(drop=True)
    except Exception as e:
        log_error(f"Erreur dimension clients: {e}")
        return pd.DataFrame()


def build_facts(achats_df: pd.DataFrame) -> pd.DataFrame:
    try:
        df = achats_df.copy()
        if "date_achat" in df.columns:
            df["date_achat"] = pd.to_datetime(df["date_achat"], errors="coerce")
        if "montant" in df.columns:
            df["montant"] = pd.to_numeric(df["montant"], errors="coerce")
        if "id_client" in df.columns:
            df["id_client"] = pd.to_numeric(df["id_client"], errors="coerce")
        return df.reset_index(drop=True)
    except Exception as e:
        log_error(f"Erreur facts achats: {e}")
        return pd.DataFrame()


def compute_kpis(facts: pd.DataFrame, dim_clients: pd.DataFrame) -> dict:
    try:
        kpis = {
            "total_transactions": int(len(facts)),
            "total_revenue": float(facts["montant"].sum()) if "montant" in facts else 0.0
        }

        if {"id_client", "montant"}.issubset(facts.columns) and {"client_id", "country"}.issubset(dim_clients.columns):
            merged = facts.merge(
                dim_clients[["client_id", "country"]],
                left_on="id_client",
                right_on="client_id",
                how="left"
            )
            ca_country = merged.groupby("country", dropna=False)["montant"].sum().reset_index()
            ca_country["montant"] = ca_country["montant"].astype(float)
            ca_country["country"] = ca_country["country"].fillna("UNKNOWN")
            kpis["revenue_by_country"] = ca_country.to_dict(orient="records")

        if "date_achat" in facts.columns:
            facts["month"] = facts["date_achat"].dt.to_period("M").astype(str)
            vol_month = facts.groupby("month").size().reset_index(name="transactions")
            vol_month["transactions"] = vol_month["transactions"].astype(int)
            kpis["volumes_month"] = vol_month.to_dict(orient="records")

        if "montant" in facts.columns:
            kpis["montant_distribution"] = {
                k: float(v)
                for k, v in facts["montant"].describe().to_dict().items()
            }

        return kpis

    except Exception as e:
        log_error(f"Erreur KPIs: {e}")
        return {}


def upload_to_gold(df: pd.DataFrame, object_name: str):
    try:
        client = get_minio_client()
        if not client.bucket_exists(BUCKET_GOLD):
            client.make_bucket(BUCKET_GOLD)

        tmp = Path.cwd() / f"_tmp_{object_name}"
        df.to_csv(tmp, index=False)
        client.fput_object(BUCKET_GOLD, object_name, str(tmp))
        tmp.unlink(missing_ok=True)

    except Exception as e:
        log_error(f"Erreur upload gold {object_name}: {e}")


def gold_ingestion_flow(
    silver_dir: str = "./data/silver",
    gold_dir: str = "./data/gold"
) -> dict:

    gold = Path(gold_dir)
    gold.mkdir(parents=True, exist_ok=True)

    clients = _read_silver(f"{silver_dir}/clients_silver.csv")
    achats = _read_silver(f"{silver_dir}/achats_silver.csv")

    dim_clients = build_dimensions(clients)
    facts_achats = build_facts(achats)

    kpis = compute_kpis(facts_achats, dim_clients)

    dim_clients.to_csv(gold / "dim_clients.csv", index=False)
    facts_achats.to_csv(gold / "fact_achats.csv", index=False)
    (gold / "kpis.json").write_text(json.dumps(kpis, indent=2, ensure_ascii=False))

    try:
        conn = sqlite3.connect(SQLITE_DB_PATH)
        dim_clients.to_sql("dim_clients", conn, if_exists="replace", index=False)
        facts_achats.to_sql("fact_achats", conn, if_exists="replace", index=False)
        conn.close()
    except Exception:
        pass

    upload_to_gold(dim_clients, "clients_gold.csv")
    upload_to_gold(facts_achats, "achats_gold.csv")

    result = {
        "dim_clients_rows": len(dim_clients),
        "fact_achats_rows": len(facts_achats),
        "kpis": kpis
    }

    (gold / "gold_report.json").write_text(json.dumps(result, indent=2, ensure_ascii=False))
    print("Gold ingestion completed")
    return result


if __name__ == "__main__":
    print(gold_ingestion_flow())
