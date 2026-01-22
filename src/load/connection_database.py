# Módulo para manejar la conexión a la base de datos BigQuery
import os
from google.cloud import bigquery
import logging

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

def get_db_connection():
    """
    Establece la conexión a BigQuery.
    
    Usa las credenciales de Google Cloud Platform para autenticarse.
    
    Retorna un cliente de BigQuery o 'None' si falla.
    """
    try:
        # Obtiene la ruta al archivo de credenciales
        creds_path = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
        if not creds_path or not os.path.exists(creds_path):
            logging.error(f"No se encontró el archivo de credenciales en {creds_path}")
            return None
        
        # Crea el cliente de BigQuery usando las credenciales de servicio
        client = bigquery.Client.from_service_account_json(creds_path)
        
        # Verifica la conexión obteniendo información del proyecto
        project_id = os.getenv("BIGQUERY_PROJECT_ID")
        if project_id:
            client.project = project_id
            logging.info(f"Conectando a BigQuery - Proyecto: {project_id}")
        else:
            logging.info("Conectando a BigQuery usando credenciales de servicio")
        
        # Prueba la conexión obteniendo el proyecto
        project = client.project
        logging.info(f"Conexión a BigQuery establecida con éxito. Proyecto: {project}")
        
        return client
    except Exception as e:
        logging.error(f"Error al crear la conexión a BigQuery: {e}")
        return None
