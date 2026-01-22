"""
Extra Credit: Pruebas que verifican la ejecución completa del pipeline,
desde la ingesta de datos hasta su almacenamiento final en el Data Warehouse.

El flujo probado: Extracción (APIs, CSV, web) -> Validación y carga a GCS -> Carga a BigQuery (DW).
Se usan mocks para GCS, BigQuery, requests y geocoding para ejecutar en CI sin credenciales.
"""

import io
import json
import os
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest


# --- Fixtures: datos mínimos válidos para cada fuente ---

@pytest.fixture
def sample_nyc_df():
    """DataFrame mínimo para CSV NYC que cumple validación y esquema de nyc_raw."""
    return pd.DataFrame([{
        "id": 1,
        "name": "Test Listing",
        "host_id": 100,
        "host_name": "Host",
        "neighbourhood_group": "Brooklyn",
        "neighbourhood": "Flatbush",
        "latitude": 40.65,
        "longitude": -73.96,
        "room_type": "Private room",
        "price": 95,
        "minimum_nights": 1,
        "number_of_reviews": 9,
        "last_review": "2019-06-03",
        "reviews_per_month": 0.73,
        "calculated_host_listings_count": 1,
        "availability_365": 0,
    }])


@pytest.fixture
def sample_bcra_response():
    """Respuesta mínima de la API BCRA que cumple validación y uso en load_data."""
    return {
        "status": "OK",
        "results": {
            "fecha": "2025-01-15",
            "detalle": [{
                "codigoMoneda": "USD",
                "tipoCotizacion": 1,
                "tipoMoneda": "Dólar",
                "descripcion": "Dólar",
                "tipoPase": 1,
                "compra": 1000.0,
                "venta": 1010.0,
            }],
        },
    }


@pytest.fixture
def sample_web_scraping_data():
    """Lista mínima para museos/atracciones con campos requeridos y coordenadas."""
    return [
        {"nombre": "Museo Test", "url": "https://example.com/m", "direccion": "Calle 1", "latitude": 40.7, "longitude": -74.0},
    ]


@pytest.fixture
def gcs_store():
    """Almacén en memoria que simula GCS: path -> contenido (str)."""
    return {}


def _make_mock_blob(path, store):
    blob = MagicMock()
    def _upload(s):
        store[path] = s
        blob.size = len(s) if s else 0
    blob.upload_from_string = _upload
    blob.reload = MagicMock()
    blob.download_as_text = lambda: store.get(path, "")
    blob.exists = MagicMock(return_value=False)
    return blob


def _make_mock_bucket(store):
    bucket = MagicMock()
    bucket.blob = lambda p: _make_mock_blob(p, store)
    return bucket


def _make_mock_storage_client(store):
    client = MagicMock()
    client.bucket = lambda _: _make_mock_bucket(store)
    return client


def _make_mock_bq_client():
    from google.cloud.exceptions import NotFound
    client = MagicMock()
    client.get_dataset = MagicMock(return_value=MagicMock())
    client.dataset = lambda ds: MagicMock()
    client.get_table = MagicMock(side_effect=NotFound(""))
    client.create_dataset = MagicMock(return_value=MagicMock())
    client.create_table = MagicMock(return_value=MagicMock())
    client.query = MagicMock(return_value=MagicMock(result=MagicMock(return_value=None)))
    job = MagicMock()
    job.result = MagicMock(return_value=None)
    client.load_table_from_dataframe = MagicMock(return_value=job)
    return client


# --- Parches de requests para extracción ---

def _mock_requests_bcra(url, *a, **kw):
    if "bcra.gob.ar" in (url or ""):
        r = MagicMock()
        r.json = lambda: {
            "status": "OK",
            "results": {
                "fecha": "2025-01-15",
                "detalle": [{"codigoMoneda": "USD", "tipoCotizacion": 1, "tipoMoneda": "Dólar", "descripcion": "D", "tipoPase": 1, "compra": 1000.0, "venta": 1010.0}],
            },
        }
        r.raise_for_status = MagicMock()
        return r
    # Páginas de listado (museos / atracciones)
    if "nuevayork.net" in (url or ""):
        r = MagicMock()
        r.raise_for_status = MagicMock()
        if "/museos" in (url or "") or "monumentos" in (url or ""):
            r.content = b'<html><div class="list-group-item"><a href="/m1">M1</a></div></html>'
        else:
            # Página de detalle (_scrape_details)
            r.content = b'<html><h3>Localización</h3><p>Calle 1</p></html>'
        return r
    return MagicMock(raise_for_status=MagicMock(), json=lambda: {}, content=b"")


# --- Test: ejecución completa del pipeline ---

@patch.dict(os.environ, {
    "GOOGLE_BUCKET_NAME": "test-bucket",
    "GOOGLE_APPLICATION_CREDENTIALS": "/tmp/dummy-creds.json",
    "BIGQUERY_PROJECT_ID": "test-project",
    "BIGQUERY_DATASET": "test_dataset",
})
@patch("os.path.exists", return_value=True)
@patch("google.cloud.storage.Client.from_service_account_json")
@patch("google.cloud.bigquery.Client.from_service_account_json")
@patch("pandas.read_csv")
@patch("requests.get", side_effect=_mock_requests_bcra)
@patch("src.extraction.extract_data.GeocodingTransformer.geocode_by_name", return_value=(40.7, -74.0))
def test_full_pipeline_from_ingestion_to_data_warehouse(
    mock_geocode,
    mock_get,
    mock_read_csv,
    mock_bq_factory,
    mock_storage_factory,
    mock_exists,
    sample_nyc_df,
):
    """
    Verifica la ejecución completa: extracción (APIs, CSV, web) -> validación y carga a GCS
    -> lectura desde GCS y carga a BigQuery (Data Warehouse).
    """
    mock_read_csv.return_value = sample_nyc_df

    gcs_store = {}
    mock_storage_factory.return_value = _make_mock_storage_client(gcs_store)
    mock_bq_factory.return_value = _make_mock_bq_client()

    # 1) Ingesta: extracción + validación + carga a GCS (run_extraction_pipeline lo hace internamente)
    from src.extraction.extract_data import run_extraction_pipeline

    result = run_extraction_pipeline()
    assert result, "La extracción debe devolver un diccionario de fuentes procesadas."
    assert len(result) >= 1, "Al menos una fuente debe haberse procesado."

    # Verificar que se subió contenido a GCS (rutas de hoy)
    now = datetime.now(timezone.utc)
    prefix = f"raw/"
    uploaded_paths = [p for p in gcs_store if p.startswith(prefix)]
    assert len(uploaded_paths) >= 1, "Debe haber al menos un archivo subido a GCS en raw/."

    # 2) Carga al Data Warehouse: desde GCS a BigQuery (run_pipeline)
    # run_pipeline lee paths de hoy; como usamos el mismo reloj, coinciden con lo subido
    from src.load.load_data import run_pipeline

    ok = run_pipeline()
    assert ok is True, "run_pipeline debe completar con éxito y cargar en BigQuery (mock)."

    # Verificar que se llamó a load_table_from_dataframe (carga al DW)
    bq = mock_bq_factory.return_value
    assert bq.load_table_from_dataframe.called, "Se debe invocar load_table_from_dataframe para cargar en el DW."
