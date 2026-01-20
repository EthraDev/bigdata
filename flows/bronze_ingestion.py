from io import BytesIO
from pathlib import Path
from datetime import datetime
import pandas
import logging

from prefect import flow, task

from config import BUCKET_BRONZE, get_minio_client, BUCKET_SOURCES

@task(name="upload_to_source", retries=2)

def upload_csv_to_source(file_path: Path | str, object_name: str, bucket_name: str = BUCKET_SOURCES) -> str:
    """Upload a CSV file to a MinIO bucket.

    Args:
        file_path: Local path to the CSV file (Path or str).
        object_name: Name of the object to create in the bucket.
        bucket_name: Target bucket name (defaults to `BUCKET_SOURCES`).

    Returns:
        The `object_name` uploaded.
    """
    client = get_minio_client()

    if not client.bucket_exists(bucket_name):
        client.make_bucket(bucket_name)

    # Ensure path is a string when passing to minio client
    client.fput_object(bucket_name, object_name, str(file_path))
    print(f"Uploaded {file_path} to bucket {bucket_name}")
    return object_name

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

def log_error(message: str):
    logging.error(message)

def generate_metadata(file_path: Path | str) -> dict:
    """Generate metadata for a given file."""
    try:
        path = Path(file_path)
        metadata = {
            "file_name": path.name,
            "file_size": path.stat().st_size,
            "file_extension": path.suffix,
            "upload_date": datetime.utcnow().isoformat() + "Z"
        }
        return metadata
    
    except Exception as e:
        log_error(f"Erreur lors de la génération des métadonnées pour {file_path}: {e}")
        return {}

@task(name="copy_to_bronze", retries=2)
def copy_to_bronze_layer(object_name: str) -> str:
    """Copy object from sources bucket to bronze bucket."""
    try:
        client = get_minio_client()
        
        if not client.bucket_exists(BUCKET_BRONZE):
            client.make_bucket(BUCKET_BRONZE)
            
        response = client.get_object(BUCKET_SOURCES, object_name)
        data = response.read()
        response.close()
        response.release_conn()
        
        client.put_object(
            BUCKET_BRONZE,
            object_name,
            BytesIO(data),
            length=len(data),
            metadata = generate_metadata(object_name)
        )
            
        print(f"Copied {object_name} from {BUCKET_SOURCES} to {BUCKET_BRONZE}")
        return object_name
    
    except Exception as e:
        log_error(f"Erreur lors de la copie de {object_name} vers la couche bronze: {e}")
        raise

@task(name="Bronze Ingestion", retries=2)
def bronze_ingestion_flow(data_dir: str = "./data/sources") -> dict:
    try:
        data_path = Path(data_dir)
        
        client_file = str(data_path / "clients.csv")
        achat_file = str(data_path / "achats.csv")
        
        client_name = upload_csv_to_source(client_file, "clients.csv")
        achats_object_name = upload_csv_to_source(achat_file, "achats.csv")
        
        bronze_clients = copy_to_bronze_layer(client_name)
        bronze_achats = copy_to_bronze_layer(achats_object_name)
        
        return {
            "clients": bronze_clients,
            "achats": bronze_achats
        }
        
    except Exception as e:
        log_error(f"Erreur lors de l'ingestion vers la couche bronze: {e}")
        raise
    
if __name__ == "__main__":
    result = bronze_ingestion_flow()
    print("Bronze ingestion completed:", result)