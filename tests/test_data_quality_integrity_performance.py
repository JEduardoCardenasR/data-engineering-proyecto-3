"""
Extra Credit: Pruebas que validan el correcto funcionamiento del pipeline,
incluyendo validaciones de integridad, calidad de datos y desempeño del sistema.
"""

import os
import time
from unittest.mock import MagicMock, patch

import pytest


# --- Calidad de datos: validate_data_quality ---

class TestValidateDataQuality:
    """Tests de la función validate_data_quality en validate_and_load_gcs."""

    def test_rechaza_datos_vacios(self):
        from src.load.validate_and_load_gcs import validate_data_quality
        assert validate_data_quality(None, "bcra_api") is False
        assert validate_data_quality([], "csv_file") is False

    def test_rechaza_bcra_sin_estructura_correcta(self):
        from src.load.validate_and_load_gcs import validate_data_quality
        assert validate_data_quality({}, "bcra_api") is False
        assert validate_data_quality({"status": "OK"}, "bcra_api") is False
        assert validate_data_quality({"status": "OK", "results": {}}, "bcra_api") is False
        assert validate_data_quality({
            "status": "OK",
            "results": {"detalle": []},
        }, "bcra_api") is False

    def test_rechaza_bcra_sin_campos_requeridos_en_detalle(self):
        from src.load.validate_and_load_gcs import validate_data_quality
        assert validate_data_quality({
            "status": "OK",
            "results": {"detalle": [{"otro": 1}], "fecha": "2025-01-01"},
        }, "bcra_api") is False

    def test_acepta_bcra_valido(self):
        from src.load.validate_and_load_gcs import validate_data_quality
        data = {
            "status": "OK",
            "results": {
                "detalle": [{"codigoMoneda": "USD", "tipoCotizacion": 1}],
                "fecha": "2025-01-01",
            },
        }
        assert validate_data_quality(data, "bcra_api") is True

    def test_rechaza_csv_sin_price_o_neighbourhood(self):
        from src.load.validate_and_load_gcs import validate_data_quality
        assert validate_data_quality([{"x": 1}], "csv_file") is False
        assert validate_data_quality([{"price": 1}], "csv_file") is False
        assert validate_data_quality([{"neighbourhood": "X"}], "csv_file") is False

    def test_acepta_csv_valido(self):
        from src.load.validate_and_load_gcs import validate_data_quality
        assert validate_data_quality([{"price": 100, "neighbourhood": "Brooklyn"}], "csv_file") is True

    def test_rechaza_web_scraping_sin_nombre_url_direccion(self):
        from src.load.validate_and_load_gcs import validate_data_quality
        assert validate_data_quality([{}], "web_scraping_museos") is False
        assert validate_data_quality([{"nombre": "A"}], "web_scraping_atracciones") is False

    def test_acepta_web_scraping_valido(self):
        from src.load.validate_and_load_gcs import validate_data_quality
        rec = {"nombre": "M", "url": "https://x.com", "direccion": "Calle 1"}
        assert validate_data_quality([rec], "web_scraping_museos") is True
        assert validate_data_quality([rec], "web_scraping_atracciones") is True


# --- Integridad: idempotencia en carga a BigQuery ---

class TestIntegrityIdempotency:
    """Tests de integridad: idempotencia (DELETE antes de INSERT) en load_dataframe_to_bigquery."""

    @patch.dict(os.environ, {
        "BIGQUERY_PROJECT_ID": "p",
        "BIGQUERY_DATASET": "d",
    })
    def test_load_dataframe_to_bigquery_ejecuta_delete_para_idempotencia(self):
        import pandas as pd
        from src.load.load_data import load_dataframe_to_bigquery
        from datetime import date

        mock_client = MagicMock()
        mock_client.query.return_value.result.return_value = None
        mock_client.load_table_from_dataframe.return_value.result.return_value = None

        df = pd.DataFrame([{"id": 1, "name": "x", "host_id": 1, "price": 100}])
        load_dataframe_to_bigquery(df, "nyc_raw", mock_client, date(2025, 1, 15))

        assert mock_client.query.called
        call_args = mock_client.query.call_args
        assert call_args is not None
        (sql,), _ = call_args
        assert "DELETE" in sql and "_load_date" in sql


# --- Integridad: esquema esperado en datos cargados ---

class TestIntegritySchema:
    """Tests de integridad: columnas mínimas esperadas en los DataFrames hacia el DW."""

    def test_nyc_raw_acepta_dataframe_con_columnas_esperadas(self):
        """Integridad: load_dataframe_to_bigquery procesa un DataFrame con las columnas de nyc_raw."""
        import pandas as pd
        from datetime import date
        from src.load.load_data import load_dataframe_to_bigquery

        df = pd.DataFrame([{
            "id": 1, "name": "Test", "host_id": 1, "host_name": "H",
            "neighbourhood_group": "Brooklyn", "neighbourhood": "Flatbush",
            "latitude": 40.0, "longitude": -74.0, "room_type": "Private",
            "price": 100.0, "minimum_nights": 1, "number_of_reviews": 0,
            "last_review": None, "reviews_per_month": 0.5,
            "calculated_host_listings_count": 1, "availability_365": 100,
        }])

        mock_client = MagicMock()
        mock_client.query.return_value.result.return_value = None
        mock_client.load_table_from_dataframe.return_value.result.return_value = None

        ok = load_dataframe_to_bigquery(df, "nyc_raw", mock_client, date(2025, 1, 15))
        assert ok is True
        assert mock_client.load_table_from_dataframe.called


# --- Desempeño ---

class TestPerformance:
    """Tests de desempeño: operaciones clave deben completar en tiempo razonable."""

    def test_validate_data_quality_completa_en_tiempo_razonable(self):
        from src.load.validate_and_load_gcs import validate_data_quality
        data = [{"price": i, "neighbourhood": f"n{i}"} for i in range(10_000)]
        t0 = time.perf_counter()
        validate_data_quality(data, "csv_file")
        elapsed = time.perf_counter() - t0
        assert elapsed < 2.0, "validate_data_quality debe completar en < 2 s para 10k registros"

    def test_validate_data_quality_bcra_grande(self):
        from src.load.validate_and_load_gcs import validate_data_quality
        data = {
            "status": "OK",
            "results": {
                "detalle": [{"codigoMoneda": "USD", "tipoCotizacion": 1} for _ in range(5000)],
                "fecha": "2025-01-01",
            },
        }
        t0 = time.perf_counter()
        validate_data_quality(data, "bcra_api")
        elapsed = time.perf_counter() - t0
        assert elapsed < 2.0, "validate_data_quality (bcra) debe completar en < 2 s para 5k registros"
