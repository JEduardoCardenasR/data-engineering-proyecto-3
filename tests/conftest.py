# conftest.py: fixtures compartidas para pytest
import os
import sys

# Asegura que el proyecto esté en el path para importar src
_PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)
