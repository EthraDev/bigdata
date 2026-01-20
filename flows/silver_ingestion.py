import json
from io import BytesIO
from pathlib import Path
import logging

try:
    from sklearn.ensemble import IsolationForest
    import joblib
except Exception as exc:
    logging.error("Missing ML dependencies (scikit-learn, joblib). Install with: pip install scikit-learn joblib")
    raise

import pandas as pd

from config import BUCKET_BRONZE, BUCKET_SILVER, get_minio_client

Path("models").mkdir(exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

def log_error(message: str):
    logging.error(message)
    
def train_anomaly_model(df, feature_cols):
    model = IsolationForest(
        n_estimators=100,
        contamination=0.02,
        random_state=42
    )
    model.fit(df[feature_cols])
    joblib.dump(model, "models/anomaly_iforest.joblib")
    
def apply_anomaly_model(df, feature_cols):
    model = joblib.load("models/anomaly_iforest.joblib")

    scores = model.decision_function(df[feature_cols])
    preds = model.predict(df[feature_cols])

    df["anomaly_score"] = scores
    df["is_anomaly"] = preds == -1

    return df


def _read_csv_local_or_minio(path_or_name: str, bucket: str = BUCKET_BRONZE) -> pd.DataFrame:
    try:
        p = Path(path_or_name)
        if p.exists():
            return pd.read_csv(p)

        client = get_minio_client()
        try:
            response = client.get_object(bucket, path_or_name)
        except Exception as exc:
            raise FileNotFoundError(f"File {path_or_name} not found locally and could not be fetched from bucket {bucket}: {exc}")

        data = response.read()
        response.close()
        response.release_conn()
        return pd.read_csv(BytesIO(data))
    
    except Exception as e:
        log_error(f"Erreur lors de la lecture du fichier {path_or_name}: {e}")
        raise


def clean_clients(df: pd.DataFrame) -> pd.DataFrame:

    try:
        df = df.rename(columns=lambda c: c.strip())

        if 'client_id' in df.columns:
            df['client_id'] = pd.to_numeric(df['client_id'], errors='coerce').astype('Int64')

        if 'email' in df.columns:
            df['email'] = df['email'].astype(str).str.lower().str.strip()

        if 'date_inscription' in df.columns:
            df['date_inscription'] = pd.to_datetime(df['date_inscription'], errors='coerce').dt.strftime('%Y-%m-%d')

        if 'country' in df.columns:
            df['country'] = df['country'].astype(str).str.title().str.strip()

        if 'client_id' in df.columns:
            df = df[df['client_id'].notna()]

        if 'client_id' in df.columns:
            df = df.drop_duplicates(subset=['client_id'])
        else:
            df = df.drop_duplicates()

        return df.reset_index(drop=True)
    
    except Exception as e:
        log_error(f"Erreur lors du nettoyage des clients: {e}")
        raise


def clean_achats(df: pd.DataFrame) -> pd.DataFrame:
    try:
        df = df.rename(columns=lambda c: c.strip())

        if 'id_achat' in df.columns:
            df['id_achat'] = pd.to_numeric(df['id_achat'], errors='coerce').astype('Int64')

        if 'id_client' in df.columns:
            df['id_client'] = pd.to_numeric(df['id_client'], errors='coerce').astype('Int64')

        if 'montant' in df.columns:
            df['montant'] = pd.to_numeric(df['montant'], errors='coerce').astype(float)

        if 'date_achat' in df.columns:
            df['date_achat'] = pd.to_datetime(df['date_achat'], errors='coerce').dt.strftime('%Y-%m-%d')

        if 'montant' in df.columns:
            df = df[df['montant'].notna()]
            df = df[df['montant'] > 0]

        if 'id_achat' in df.columns and df['id_achat'].notna().any():
            df = df.drop_duplicates(subset=['id_achat'])
        else:
            subset = [c for c in ('id_client', 'date_achat', 'montant', 'produit') if c in df.columns]
            df = df.drop_duplicates(subset=subset)

        ml_features = ['montant']

        model_path = Path("models/anomaly_iforest.joblib")
        Path("models").mkdir(exist_ok=True)

        if not model_path.exists():
            logging.info("Training anomaly detection model...")
            train_anomaly_model(df, ml_features)
        else:
            logging.info("Anomaly model already exists, skipping training")

        df = apply_anomaly_model(df, ml_features)

        df["quality_score"] = (
            1 - df["anomaly_score"].rank(pct=True)
        )

        return df.reset_index(drop=True)
    
    except Exception as e:
        log_error(f"Erreur lors du nettoyage des achats: {e}")
        raise


def quality_checks(df: pd.DataFrame) -> dict:
    return {
        'n_rows': int(len(df)),
        'nulls_per_column': df.isna().sum().to_dict(),
        'n_duplicates': int(df.duplicated().sum())
    }


def upload_file_to_silver(local_path: Path, object_name: str) -> str:
    try:
        client = get_minio_client()
        if not client.bucket_exists(BUCKET_SILVER):
            client.make_bucket(BUCKET_SILVER)

        client.fput_object(BUCKET_SILVER, object_name, str(local_path))
        return object_name
    
    except Exception as e:
        log_error(f"Erreur lors du téléchargement de {local_path} vers la couche silver: {e}")
        raise


def silver_ingestion_flow(data_dir: str = './data/sources', output_dir: str = './data/silver', upload_to_minio: bool = False) -> dict:
    data_path = Path(data_dir)
    out_path = Path(output_dir)
    out_path.mkdir(parents=True, exist_ok=True)

    clients_src = str(data_path / 'clients.csv')
    achats_src = str(data_path / 'achats.csv')

    clients_df = _read_csv_local_or_minio(clients_src)
    achats_df = _read_csv_local_or_minio(achats_src)

    initial = {
        'clients': {'rows': len(clients_df), 'columns': clients_df.columns.tolist()},
        'achats': {'rows': len(achats_df), 'columns': achats_df.columns.tolist()}
    }

    clients_clean = clean_clients(clients_df)
    achats_clean = clean_achats(achats_df)

    qc_clients = quality_checks(clients_clean)
    qc_achats = quality_checks(achats_clean)

    clients_out = out_path / 'clients_silver.csv'
    achats_out = out_path / 'achats_silver.csv'
    clients_clean.to_csv(clients_out, index=False)
    achats_clean.to_csv(achats_out, index=False)

    result = {
        'initial': initial,
        'clients': {
            'path': str(clients_out),
            'qc': qc_clients
        },
        'achats': {
            'path': str(achats_out),
            'qc': qc_achats
        }
    }

    if upload_to_minio:
        upload_file_to_silver(clients_out, 'clients_silver.csv')
        upload_file_to_silver(achats_out, 'achats_silver.csv')

    (out_path / 'silver_report.json').write_text(json.dumps(result, indent=2, ensure_ascii=False))

    print('Silver ingestion completed. Report saved to', out_path / 'silver_report.json')
    return result


if __name__ == '__main__':
    res = silver_ingestion_flow(upload_to_minio=True)
    print(res)
