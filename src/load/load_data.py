import os
import io
import json
import logging
import pandas as pd
from google.cloud import storage, bigquery
from datetime import date, datetime, timezone
from google.cloud.exceptions import NotFound

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

def get_db_connection():
    """
    Genera y devuelve un cliente de BigQuery para la conexión.
    """
    try:
        creds_path = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
        if not creds_path or not os.path.exists(creds_path):
            logging.error(f"No se encontró el archivo de credenciales en {creds_path}")
            return None
        
        project_id = os.getenv("BIGQUERY_PROJECT_ID")
        client = bigquery.Client.from_service_account_json(creds_path, project=project_id)
        
        logging.info(f"Conectando a BigQuery - Proyecto: {project_id}")
        
        # Verifica la conexión
        client.get_dataset(client.dataset(os.getenv("BIGQUERY_DATASET", "pipeline_db")))
        logging.info("Conexión a BigQuery establecida con éxito. ✅")
        
        return client
    except Exception as e:
        logging.error(f"Error de conexión a BigQuery: {e}")
        return None

def create_all_tables(client):
    """
    Crea todas las tablas en BigQuery si no existen.
    """
    try:
        project_id = os.getenv("BIGQUERY_PROJECT_ID")
        dataset_id = os.getenv("BIGQUERY_DATASET", "pipeline_db")
        location = os.getenv("BIGQUERY_LOCATION", "US")
        
        # Crea el dataset si no existe
        dataset_ref = bigquery.Dataset(f"{project_id}.{dataset_id}")
        dataset_ref.location = location
        try:
            client.get_dataset(dataset_ref)
            logging.info(f"Dataset '{dataset_id}' ya existe.")
        except NotFound:
            dataset = client.create_dataset(dataset_ref, exists_ok=True)
            logging.info(f"Dataset '{dataset_id}' creado exitosamente.")
        
        # Columna _load_date para idempotencia: re-ejecuciones del mismo día
        # reemplazan los datos de ese día en lugar de duplicarlos.
        _load_date_field = bigquery.SchemaField('_load_date', 'DATE', mode='NULLABLE')

        # Define los esquemas de las tablas
        tables_schema = {
            'nyc_raw': [
                bigquery.SchemaField('id', 'INTEGER', mode='REQUIRED'),
                bigquery.SchemaField('name', 'STRING'),
                bigquery.SchemaField('host_id', 'INTEGER'),
                bigquery.SchemaField('host_name', 'STRING'),
                bigquery.SchemaField('neighbourhood_group', 'STRING'),
                bigquery.SchemaField('neighbourhood', 'STRING'),
                bigquery.SchemaField('latitude', 'NUMERIC'),
                bigquery.SchemaField('longitude', 'NUMERIC'),
                bigquery.SchemaField('room_type', 'STRING'),
                bigquery.SchemaField('price', 'NUMERIC'),
                bigquery.SchemaField('minimum_nights', 'INTEGER'),
                bigquery.SchemaField('number_of_reviews', 'INTEGER'),
                bigquery.SchemaField('last_review', 'DATE'),
                bigquery.SchemaField('reviews_per_month', 'NUMERIC'),
                bigquery.SchemaField('calculated_host_listings_count', 'INTEGER'),
                bigquery.SchemaField('availability_365', 'INTEGER'),
                _load_date_field,
            ],
            'bcra_raw': [
                bigquery.SchemaField('fecha', 'DATE', mode='REQUIRED'),
                bigquery.SchemaField('tipoMoneda', 'STRING'),
                bigquery.SchemaField('descripcion', 'STRING'),
                bigquery.SchemaField('codigoMoneda', 'STRING'),
                bigquery.SchemaField('tipoPase', 'NUMERIC'),
                bigquery.SchemaField('tipoCotizacion', 'NUMERIC'),
                bigquery.SchemaField('compra', 'NUMERIC'),
                bigquery.SchemaField('venta', 'NUMERIC'),
                _load_date_field,
            ],
            'atracciones_raw': [
                bigquery.SchemaField('nombre', 'STRING'),
                bigquery.SchemaField('url', 'STRING'),
                bigquery.SchemaField('direccion', 'STRING'),
                bigquery.SchemaField('latitude', 'NUMERIC'),
                bigquery.SchemaField('longitude', 'NUMERIC'),
                _load_date_field,
            ],
            'museos_raw': [
                bigquery.SchemaField('nombre', 'STRING'),
                bigquery.SchemaField('url', 'STRING'),
                bigquery.SchemaField('direccion', 'STRING'),
                bigquery.SchemaField('latitude', 'NUMERIC'),
                bigquery.SchemaField('longitude', 'NUMERIC'),
                _load_date_field,
            ],
        }

        def _add_load_date_if_missing(c, tid):
            try:
                c.query(f"ALTER TABLE `{tid}` ADD COLUMN _load_date DATE").result()
                logging.info(f"Columna _load_date añadida a la tabla existente (para idempotencia).")
            except Exception as e:
                if "Duplicate" in str(e) or "already exists" in str(e).lower():
                    pass
                else:
                    raise

        # Crea las tablas si no existen; en tablas existentes asegura _load_date
        for table_name, schema in tables_schema.items():
            table_id = f"{project_id}.{dataset_id}.{table_name}"
            try:
                client.get_table(table_id)
                logging.info(f"Tabla '{table_name}' ya existe.")
                _add_load_date_if_missing(client, table_id)
            except NotFound:
                table_ref = bigquery.Table(table_id, schema=schema)
                client.create_table(table_ref)
                logging.info(f"Tabla '{table_name}' creada exitosamente.")
        
        logging.info("Todas las tablas han sido creadas exitosamente. ✨")
        return True
    except Exception as e:
        logging.error(f"Error al crear las tablas: {e}")
        return False

def read_data_from_gcs(bucket_name, file_path):
    """Lee el contenido de un archivo desde Google Cloud Storage (GCS) como texto."""
    creds_path = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
    if not creds_path or not os.path.exists(creds_path):
        logging.error(f"No se encontró el archivo de credenciales en {creds_path}")
        return False
    client = storage.Client.from_service_account_json(creds_path)
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(file_path)
    try:
        data = blob.download_as_text()
        logging.info(f"Datos leídos de GCS: {file_path}")
        return data
    except Exception as e:
        logging.error(f"Error al leer datos de GCS ({file_path}): {e}")
        return None

def load_dataframe_to_bigquery(
    df: pd.DataFrame, table_name: str, client: bigquery.Client, load_date: date
):
    """
    Carga un DataFrame en una tabla de BigQuery de forma idempotente.

    Antes de insertar, elimina cualquier fila con _load_date = load_date en esa
    tabla. Así, re-ejecutar el pipeline el mismo día no duplica datos.
    """
    if df.empty:
        logging.warning(f"DataFrame '{table_name}' está vacío. No se cargará nada.")
        return True

    try:
        project_id = os.getenv("BIGQUERY_PROJECT_ID")
        dataset_id = os.getenv("BIGQUERY_DATASET", "pipeline_db")
        table_id = f"{project_id}.{dataset_id}.{table_name}"

        # Idempotencia: borrar datos del mismo día antes de insertar
        qj = bigquery.QueryJobConfig(
            query_parameters=[bigquery.ScalarQueryParameter("load_date", "DATE", load_date)]
        )
        delete_sql = f"DELETE FROM `{table_id}` WHERE _load_date = @load_date"
        client.query(delete_sql, job_config=qj).result()
        logging.info(f"Idempotencia: eliminadas filas previas con _load_date = {load_date} en '{table_name}'.")

        # Limpia los datos: convierte NaN a None
        df_cleaned = df.where(pd.notna(df), None)

        # Maneja fechas especiales
        if "last_review" in df_cleaned.columns:
            df_cleaned["last_review"] = pd.to_datetime(df_cleaned["last_review"], errors="coerce").dt.date
            df_cleaned["last_review"] = df_cleaned["last_review"].where(df_cleaned["last_review"].notna(), None)

        # Añade _load_date para trazabilidad e idempotencia
        df_cleaned["_load_date"] = load_date

        # Convierte diccionarios y listas a JSON strings
        for col in df_cleaned.columns:
            if len(df_cleaned) > 0 and isinstance(
                df_cleaned[col].iloc[0] if not df_cleaned[col].empty else None, (dict, list)
            ):
                df_cleaned[col] = df_cleaned[col].apply(
                    lambda x: json.dumps(x) if isinstance(x, (dict, list)) else x
                )

        job_config = bigquery.LoadJobConfig(
            write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
            source_format=bigquery.SourceFormat.PARQUET,
        )
        job = client.load_table_from_dataframe(df_cleaned, table_id, job_config=job_config)
        job.result()

        logging.info(f"Datos cargados correctamente en la tabla '{table_name}' en BigQuery. 🎉")
        return True
    except Exception as e:
        logging.error(f"Error al cargar DataFrame '{table_name}' en BigQuery: {e}")
        return False

def run_pipeline() -> bool:
    """
    Orquesta y ejecuta el pipeline de carga a BigQuery.
    """
    client = None
    try:
        logging.info("=== Iniciando el pipeline de datos (EL) para BigQuery ===")
        now = datetime.now(timezone.utc)
        bucket_name = os.getenv("GOOGLE_BUCKET_NAME")
        if not bucket_name:
            logging.error("GOOGLE_BUCKET_NAME no está definido. Configúralo en .env")
            return False

        paths = {
            "bcra": f"raw/bcra_api/{now.year}/{now.month:02d}/{now.day:02d}/bcra_api.json",
            "nyc": f"raw/nyc_csv_file/{now.year}/{now.month:02d}/{now.day:02d}/nyc_csv_file.csv",
            "atracciones": f"raw/atracciones_web_scrapping/{now.year}/{now.month:02d}/{now.day:02d}/atracciones_web_scrapping.json",
            "museos": f"raw/museos_web_scrapping/{now.year}/{now.month:02d}/{now.day:02d}/museos_web_scrapping.json"
        }

        dataframes = {}
        for key, path in paths.items():
            data = read_data_from_gcs(bucket_name, path)
            if data is None:
                logging.error(f"No se pudo leer '{key}' desde GCS. Pipeline detenido.")
                return False
            
            if path.endswith('.json'):
                json_data = json.loads(data)
                if key == 'bcra':
                    df_bcra = pd.DataFrame(json_data['results']['detalle'])
                    df_bcra['fecha'] = pd.to_datetime(json_data['results']['fecha']).date()
                    dataframes[key] = df_bcra
                else:
                    dataframes[key] = pd.DataFrame(json_data)
            elif path.endswith('.csv'):
                dataframes[key] = pd.read_csv(io.StringIO(data))
        
        logging.info("Dataframes creados con éxito a partir de los datos de GCS.")

        client = get_db_connection()
        if not client:
            logging.error("No se pudo obtener el cliente de BigQuery.")
            return False

        if not create_all_tables(client):
            return False

        load_date = now.date()
        success = True

        if not load_dataframe_to_bigquery(dataframes["bcra"], "bcra_raw", client, load_date):
            success = False
        if not load_dataframe_to_bigquery(dataframes["nyc"], "nyc_raw", client, load_date):
            success = False
        if not load_dataframe_to_bigquery(dataframes["atracciones"], "atracciones_raw", client, load_date):
            success = False
        if not load_dataframe_to_bigquery(dataframes["museos"], "museos_raw", client, load_date):
            success = False

        if success:
            logging.info("Carga de datos finalizada correctamente. ✅")
        else:
            logging.error("Carga a BigQuery fallida. Terminando el pipeline. ❌")
        
        return success

    except Exception as e:
        logging.error(f"Error en el pipeline de datos: {e}")
        return False
    finally:
        if client:
            logging.info("Conexión a BigQuery cerrada.")
