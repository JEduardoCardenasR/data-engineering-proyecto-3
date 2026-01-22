# Pipeline de Datos ELT con Apache Airflow, dbt y Docker

## Resumen del Proyecto

Este proyecto implementa un pipeline de datos de tipo **ELT** (Extraer, Cargar, Transformar) utilizando un stack de tecnologías moderno y escalable. El objetivo principal es extraer datos de diversas fuentes, cargarlos en BigQuery y transformarlos con `dbt` para crear modelos de negocio, listos para análisis y visualización.

El orquestador principal del pipeline es **Apache Airflow**, que gestiona y monitorea cada una de las tareas. Las transformaciones se realizan con **dbt (data build tool)**, y todo el entorno se ejecuta en contenedores de **Docker**, garantizando un ambiente de desarrollo consistente y reproducible.

## Ejecución del DAG en Airflow
Una vez que el entorno de Docker esté activo y Airflow esté en funcionamiento, puedes ejecutar el pipeline siguiendo estos pasos:

1. Accede a la UI de Airflow: Abre tu navegador y navega a la URL donde se ejecuta el Airflow Webserver (por defecto, http://localhost:8085).

2. Habilita el DAG: En la página principal de DAGs, busca el DAG llamado full_elt_pipeline. Verás que está deshabilitado por defecto. Haz clic en el interruptor para habilitarlo.

3. Ejecución Manual: Para iniciar una ejecución manual del pipeline, haz clic en el botón de "Play" (Run DAG) en la fila del DAG.

4. Ejecución Automática: El DAG está configurado para ejecutarse automáticamente todos los días a las 9 AM (hora UTC), según lo definido por el parámetro schedule en el código del DAG.

5. Monitoreo: El DAG comenzará a ejecutarse y podrás monitorear el estado de cada tarea en la vista de gráfico (Graph View) para ver cómo se ejecuta de principio a fin.

## Arquitectura del Pipeline

El proceso sigue un modelo **ELT**: los datos se extraen (APIs, CSV, web scraping), se cargan en GCS y BigQuery, y se transforman con **dbt** dentro del warehouse. **Airflow** orquesta el flujo y **Docker** garantiza un entorno reproducible.

![Arquitectura del Pipeline](ghapics/img/arquitectura.png)

**Documento técnico completo (Avance 1):** [AVANCE_1_Diseño_Arquitectura.md](AVANCE_1_Diseño_Arquitectura.md) — objetivo, etapas ELT, capas del Data Warehouse (Raw, Staging, Silver, Gold), justificación de herramientas, fuentes de datos y relación con las preguntas de negocio.

## Estructura del Proyecto

El proyecto está organizado de manera modular, con cada carpeta cumpliendo un rol específico:
```
.
├── .github/
│   └── workflows/         # CI: data_pipeline_ci.yml (DAG, dbt parse, pytest; dbt test si hay GCP_SA_KEY)
├── tests/                 # Tests con pytest: test_imports, test_pipeline_full_execution (E2E), test_data_quality_integrity_performance
├── airflow/
│   └── dags/              # Archivos DAG de Airflow para la orquestación
│       └── full_elt_pipeline.py
├── data/                  # Datos de entrada (p. ej. AB_NYC.csv) consumidos por la extracción
├── dbt_profiles/          # Perfiles de conexión de dbt (profiles.yml)
├── logs/                  # Logs generados por Airflow
├── src/                   # Módulos de Python para la lógica del pipeline
│   ├── extraction/        # Scripts de extracción de datos
│   ├── load/              # Scripts de carga de datos
│   └── transformation/    # Proyecto dbt (modelos SQL: staging, silver, gold)
├── ghapics/               # Visualizaciones y análisis de preguntas de negocio
├── requirements.txt       # Archivo de dependencias
├── docker-compose.yml     # Definición de servicios de Docker
├── Dockerfile             # Imagen de Airflow y pipeline (docker-compose)
├── Dockerfile.extraction  # Imagen liviana solo del script de extracción (APIs, scraping, CSV → GCS)
├── requirements-extraction.txt  # Dependencias mínimas para Dockerfile.extraction
├── env.example            # Plantilla para .env (copiar y completar)
├── AVANCE_1_Diseño_Arquitectura.md  # Documento técnico del Avance 1 (diseño del pipeline ELT)
└── readme.md              # Este archivo

```

## Guía Paso a Paso: El Proceso de Construcción

Este `README` describe la configuración y el flujo del pipeline.

### Paso 1: Configuración del Entorno

Copie `env.example` a `.env` y complete las variables (BigQuery, GCP, Airflow). Cree la carpeta `secrets/` y coloque en ella el archivo de credenciales de GCP (la ruta se define en `GOOGLE_APPLICATION_CREDENTIALS`). Asegúrese de que `data/` contenga `AB_NYC.csv` para que la extracción funcione. Los servicios de Airflow (webserver y scheduler) se definen en `docker-compose.yml`; la imagen se construye con el `Dockerfile`.

### Paso 2: La Orquestación con Apache Airflow

El DAG [full_elt_pipeline.py](airflow/dags/full_elt_pipeline.py) orquesta: `extract_data_from_sources` (ejecuta [extract_data.py](src/extraction/extract_data.py) y [validate_and_load_gcs.py](src/load/validate_and_load_gcs.py) para extraer y cargar en GCS), `load_raw_data_to_bigquery` ([load_data.py](src/load/load_data.py)) y el proyecto dbt.

### Paso 3: Transformación con dbt

dbt transforma los datos raw en BigQuery en capas: **staging** (`stg_*`), **silver** (`int_*`) y **gold** (`dm_*`). Para la definición de cada capa, propósito, justificación de tecnologías y análisis de fuentes, ver [AVANCE_1_Diseño_Arquitectura.md](AVANCE_1_Diseño_Arquitectura.md).

### Paso 4: Exploración y Análisis con Jupyter

El notebook [analisis_preguntas_negocio.ipynb](ghapics/analisis_preguntas_negocio.ipynb) se conecta a BigQuery (o al CSV `data/AB_NYC.csv` como respaldo), consulta los modelos gold y genera gráficos con `pandas`, `seaborn` y `matplotlib` para las preguntas de negocio (precio por barrio y distrito, tipo de habitación y revenue, anfitriones, concentración de alojamientos, evolución de reseñas, etc.).

### Imagen Docker del script de extracción (Dockerfile.extraction)

Para ejecutar **solo** la extracción y la carga a GCS (sin Airflow), se puede usar la imagen liviana `Dockerfile.extraction` (base `python:3.10-slim`):

```bash
# Construir la imagen
docker build -f Dockerfile.extraction -t pipeline-extraction:latest .

# Ejecutar (pasar variables de entorno y montar credenciales según tu .env)
docker run --env-file .env -v "$(pwd)/secrets:/secrets" -e GOOGLE_APPLICATION_CREDENTIALS=/secrets/google-cloud-credenciales.json pipeline-extraction:latest
```

Ajuste la ruta de `GOOGLE_APPLICATION_CREDENTIALS` y el volumen de `secrets` a su entorno. El `Dockerfile` principal (Airflow) no se modifica; `docker-compose` sigue usando `Dockerfile` como hasta ahora.

### CI/CD (GitHub Actions)

En cada push o pull request a `main`, el workflow `data_pipeline_ci.yml` ejecuta:

- **Validar DAG, dbt parse y pytest**: comprobación de sintaxis de los DAGs (`compileall`), `dbt deps` y `dbt parse` (sin conexión a BigQuery), y `pytest tests/`. Incluye tests de ejecución completa del pipeline (ingesta → GCS → DW) y de integridad, calidad de datos y desempeño.

- **dbt test (BigQuery)** (opcional): si en el repositorio está configurado el secret `GCP_SA_KEY` (contenido JSON de la cuenta de servicio de GCP), se ejecutan `dbt compile` y `dbt test` contra BigQuery. Opcionalmente se pueden usar `BIGQUERY_PROJECT_ID` y `BIGQUERY_DATASET`; si no existen, se usan `proyecto-elt` y `pipeline_db`.
