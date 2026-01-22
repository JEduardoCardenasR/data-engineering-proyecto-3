"""Comprueba que los módulos principales del pipeline se pueden importar."""


def test_import_extract():
    from src.extraction.extract_data import run_extraction_pipeline

    assert callable(run_extraction_pipeline)


def test_import_load():
    from src.load.load_data import run_pipeline

    assert callable(run_pipeline)
