# Avance 1 — Diseño de la Arquitectura del Pipeline ELT

## Contexto del proyecto y rol

Se diseña e implementa un pipeline **ELT** para una empresa en proceso de expansión que necesita modernizar su infraestructura para integrar y analizar grandes volúmenes de datos procedentes de múltiples fuentes. Como responsable técnico del diseño, el objetivo es definir la arquitectura que servirá como base del sistema: análisis de fuentes a partir de preguntas de negocio, selección y justificación de herramientas, y definición de las capas del Data Warehouse.

---

## 1. Descripción general del pipeline ELT

### Objetivo del pipeline

Extraer datos de diversas fuentes (APIs, archivos planos y web scraping), cargarlos en un almacenamiento en la nube y en BigQuery, y transformarlos con **dbt** para generar modelos de negocio listos para análisis y visualización. El pipeline permite tomar decisiones estratégicas sobre alojamientos en NYC, tipos de habitación, anfitriones, precios y disponibilidad.

### Etapas ELT (Extract, Load, Transform)

| Etapa | Descripción | Herramientas |
|-------|-------------|--------------|
| **Extract** | Obtención de datos desde APIs (BCRA), archivo CSV (AB_NYC) y web scraping (museos y atracciones en nuevayork.net). Incluye validación básica y geocodificación para atracciones. | Python, `requests`, `BeautifulSoup`, `pandas` |
| **Load** | Carga de datos crudos en **Google Cloud Storage (GCS)** como zona de aterrizaje (formato JSON/CSV) y posterior transferencia a **BigQuery** en tablas `*_raw`, sin transformar. | GCS, BigQuery, `google-cloud-storage`, `google-cloud-bigquery` |
| **Transform** | Transformación dentro de BigQuery mediante modelos **dbt**: limpieza, uniones, enriquecimiento (p. ej. cotizaciones BCRA, distancias a atracciones) y generación de data marts. | dbt, BigQuery (SQL) |

### Contexto y necesidades que aborda

El equipo directivo requiere una solución que:

- Recopile y transforme grandes volúmenes de datos de forma automatizada.
- Integre fuentes heterogéneas: datos abiertos (CSV), APIs institucionales y datos obtenidos por web scraping.
- Entregue datasets listos para análisis (precios, disponibilidad, revenue, concentración por barrio/distrito, evolución de reseñas) y visualización en Jupyter o herramientas de BI.

El orquestador **Apache Airflow** ejecuta el flujo de forma programada (diaria) y en contenedores **Docker** para un entorno reproducible. **GitHub Actions** se usa para CI/CD.

---

## 2. Diagrama de arquitectura

El siguiente diagrama representa la arquitectura del pipeline: fuentes, herramientas por etapa y flujo de datos.

![Arquitectura del Pipeline](ghapics/img/arquitectura.png)

### Fuentes de datos (diferenciadas por tipo)

| Tipo | Fuente | Origen / URL |
|------|--------|--------------|
| **API** | BCRA (cotizaciones) | `https://api.bcra.gob.ar/estadisticascambiarias/v1.0/Cotizaciones` |
| **Archivo plano (CSV)** | Airbnb NYC | `data/AB_NYC.csv` |
| **Web scraping** | Museos NYC | `https://www.nuevayork.net/museos` |
| **Web scraping** | Monumentos y atracciones NYC | `https://www.nuevayork.net/monumentos-atracciones` |

### Herramientas por etapa

| Etapa | Herramientas / componentes |
|-------|----------------------------|
| Extracción | Scripts Python (`extract_data.py`), `requests`, `BeautifulSoup`, `pandas` |
| Carga a almacenamiento | GCS (bucket, rutas `raw/...`), `validate_and_load_gcs.py` |
| Carga a almacenamiento analítico | BigQuery (tablas `*_raw`), `load_data.py` |
| Transformación | **dbt** (proyecto en `src/transformation`), modelos SQL en BigQuery |
| Orquestación | **Apache Airflow** (DAG `full_elt_pipeline`), **Docker** |
| Análisis y visualización | **Jupyter Notebook** (`ghapics/analisis_preguntas_negocio.ipynb`), `pandas`, `seaborn`, `matplotlib` |
| CI/CD | **GitHub Actions** (`data_pipeline_ci.yml`) |

### Flujo de datos

1. **Fuentes** → Scripts Python (extracción y validación) → **GCS** (`raw/<fuente>/<año>/<mes>/<día>/`).
2. **GCS** → `load_data.py` (lectura y carga) → **BigQuery** (tablas `nyc_raw`, `bcra_raw`, `atracciones_raw`, `museos_raw`).
3. **BigQuery (raw)** → **dbt** (staging → silver → gold) → modelos `stg_*`, `int_*`, `dm_*`.
4. **BigQuery (gold)** → Jupyter Notebook / BI para análisis y visualización.

---

## 3. Definición de capas del Data Warehouse

### 3.1 Capa Raw (almacenamiento sin transformar)

| Aspecto | Descripción |
|---------|-------------|
| **Ubicación** | GCS: rutas `raw/<fuente>/<año>/<mes>/<día>/` (JSON o CSV). BigQuery: tablas `nyc_raw`, `bcra_raw`, `atracciones_raw`, `museos_raw` en el dataset `pipeline_db`. |
| **Propósito** | Almacenar los datos tal como se obtienen de las fuentes, sin limpieza ni cambios de esquema. Actúa como zona de aterrizaje y respaldo histórico. |
| **Rol** | Permitir reprocesamiento ante fallos, auditoría y trazabilidad. Los datos se cargan en BigQuery con el esquema original para que dbt los consuma desde `sources`. |

### 3.2 Capa Staging (dbt) — primera transformación

| Aspecto | Descripción |
|---------|-------------|
| **Modelos** | `stg_listings`, `stg_currencies`, `stg_attractions`, `stg_museums`. |
| **Propósito** | Limpiar, renombrar columnas, estandarizar tipos (p. ej. `LOWER(TRIM(...))` en distritos y barrios) y filtrar registros inválidos (p. ej. `price > 0`). |
| **Rol** | Unificar el esquema y la calidad de las tablas raw para que las capas superiores trabajen sobre datos consistentes. |

### 3.3 Capa intermedia / transformada (Silver)

| Aspecto | Descripción |
|---------|-------------|
| **Modelos** | `int_listings_with_metrics` (listados con métricas: revenue estimado, disponibilidad, fechas, etc.) e `int_all_attractions` (unión de museos y atracciones con geocodificación). |
| **Propósito** | Unir y enriquecer datos de staging (listados + BCRA para conversión USD/ARS, listados + atracciones para distancias). |
| **Rol** | Constituir la capa de negocio reutilizable sobre la que se construyen los data marts. |

### 3.4 Capa de consumo / modelo de negocio (Gold)

| Aspecto | Descripción |
|---------|-------------|
| **Modelos** | `dm_listings` (tabla de hechos a nivel listado), `dm_listings_by_location`, `dm_listings_by_room_type`, `dm_listings_by_host`. |
| **Propósito** | Ofrecer datasets agregados o detallados listos para dashboards, informes y el notebook de análisis. |
| **Rol** | Responder de forma directa las preguntas de negocio (precios por barrio/distrito, revenue por tipo de habitación, concentración de alojamientos, anfitriones, evolución de reseñas, etc.). |

---

## 4. Justificación de herramientas y tecnologías

Se evalúa cada tecnología según: **escalabilidad**, **facilidad de integración**, **rendimiento** y **adecuación al problema**.

### Python (extracción y carga)

| Criterio | Evaluación |
|----------|------------|
| **Escalabilidad** | Permite procesar por lotes y paralelizar con `multiprocessing` o tareas Airflow si se requiere. Para volúmenes muy grandes, la lógica puede trasladarse a Dataflow o Cloud Functions. |
| **Facilidad de integración** | Amplio ecosistema de librerías (`requests`, `BeautifulSoup`, `pandas`, clientes GCP). Se integra con Airflow mediante `PythonOperator`. |
| **Rendimiento** | Adecuado para ingestas diarias y fuentes de tamaño moderado. El cuello de botella suele estar en las APIs o en el scraping, no en Python. |
| **Adecuación** | Idóneo para orquestar APIs, scraping y carga a GCS/BigQuery con validaciones y lógica de negocio. |

### Google Cloud Storage (GCS)

| Criterio | Evaluación |
|----------|------------|
| **Escalabilidad** | Almacenamiento prácticamente ilimitado y alto rendimiento. Soporta múltiples fuentes y particionado por fecha (`raw/.../año/mes/día`). |
| **Facilidad de integración** | Integración nativa con BigQuery (carga desde GCS), con clientes oficiales en Python. |
| **Rendimiento** | Baja latencia y alto throughput. Adecuado como buffer entre extracción y BigQuery. |
| **Adecuación** | Cumple el rol de zona de aterrizaje para datos crudos y permite reprocesar sin volver a las fuentes. |

### BigQuery

| Criterio | Evaluación |
|----------|------------|
| **Escalabilidad** | Almacenamiento y cómputo separados; escala automática. Soporta TB/PB sin gestión de infraestructura. |
| **Facilidad de integración** | Conectores para dbt, Airflow, Jupyter, BI. Carga desde GCS y DataFrames. |
| **Rendimiento** | Consultas SQL sobre grandes volúmenes en segundos. Ideal para transformaciones ELT y modelos analíticos. |
| **Adecuación** | Base de datos de destino del pipeline: raw, staging, silver y gold. Permite ejecutar toda la transformación en el mismo motor. |

### dbt (data build tool)

| Criterio | Evaluación |
|----------|------------|
| **Escalabilidad** | Los modelos se ejecutan en BigQuery; la escalabilidad depende del motor. dbt escala bien en número de modelos y DAGs. |
| **Facilidad de integración** | Integración nativa con BigQuery y con Airflow (p. ej. mediante Cosmos / `BashOperator`). Código en SQL y YAML, versionable. |
| **Rendimiento** | Aprovecha el motor de BigQuery. Las vistas/tablas materializadas se optimizan en el warehouse. |
| **Adecuación** | Encaja con el enfoque ELT: transformaciones en SQL, documentación, tests y capas (staging, silver, gold) bien definidas. |

### Apache Airflow

| Criterio | Evaluación |
|----------|------------|
| **Escalabilidad** | Permite muchos DAGs y tareas. Para cargas muy altas se puede usar KubernetesExecutor o despliegues gestionados (Cloud Composer). |
| **Facilidad de integración** | Operadores para Python, Bash, BigQuery, GCS, etc. Integración con dbt (Cosmos en este proyecto). |
| **Rendimiento** | Overhead bajo para pipelines diarios. La programación y el reintento se gestionan de forma centralizada. |
| **Adecuación** | Adecuado para orquestar Extract → Load → dbt de forma secuencial, con reintentos y monitoreo. |

### Docker

| Criterio | Evaluación |
|----------|------------|
| **Escalabilidad** | Los contenedores se replican según necesidad. El pipeline actual corre en uno o pocos nodos. |
| **Facilidad de integración** | Imagen única con Airflow, dbt, Python y dependencias. `docker-compose` orquesta webserver y scheduler. |
| **Rendimiento** | Overhead mínimo. Mismo rendimiento que ejecución nativa para estos workloads. |
| **Adecuación** | Garantiza un entorno reproducible entre desarrollo y producción, evitando conflictos de versiones. |

### Jupyter Notebook

| Criterio | Evaluación |
|----------|------------|
| **Escalabilidad** | Análisis interactivo. Para reportes automatizados a gran escala se pueden usar jobs programados o herramientas de BI. |
| **Facilidad de integración** | Conexión a BigQuery vía `google-cloud-bigquery` y `pandas`. Consume directamente los modelos gold. |
| **Rendimiento** | Depende de las consultas a BigQuery y del volumen de datos leídos en memoria. |
| **Adecuación** | Muy adecuado para exploración, respuestas a preguntas de negocio y generación de gráficos para el Avance 1. |

---

## 5. Identificación y análisis de fuentes de datos

### 5.1 Preguntas de negocio

El pipeline y los modelos gold están diseñados para responder las siguientes preguntas (desarrolladas en `ghapics/analisis_preguntas_negocio.ipynb`):

1. ¿Cuál es el precio promedio de los alojamientos por barrio y distrito?
2. ¿Qué tipo de habitación es el más ofrecido y cuál genera mayor revenue estimado?
3. ¿Cuáles son los anfitriones con más propiedades listadas y cómo varían sus precios?
4. ¿Cuáles son las diferencias de disponibilidad anual entre barrios y tipos de habitación?
5. ¿Cómo evoluciona el número de reseñas por mes en los diferentes distritos?
6. ¿Qué barrios tienen la mayor concentración de alojamientos activos?
7. ¿Cómo es la distribución de precios y cuáles son los outliers?
8. ¿Qué relación hay entre disponibilidad anual y reseñas (proxy de ocupación)?

### 5.2 Clasificación de fuentes: internas y externas

| Fuente | Tipo (interno/externo) | Descripción |
|--------|------------------------|-------------|
| **AB_NYC (CSV)** | **Externa** (datos abiertos) | Dataset público de listados de Airbnb en NYC. Se trata como fuente de negocio principal para precios, barrios, anfitriones, disponibilidad y reseñas. |
| **API BCRA** | **Externa** | Cotizaciones de monedas. Permite convertir precios de USD a ARS en los modelos (p. ej. `dm_listings`). |
| **Web scraping museos (nuevayork.net)** | **Externa** | Listado de museos con nombre, URL y dirección; se geocodifica para enriquecer listados con distancia a atracciones. |
| **Web scraping atracciones (nuevayork.net)** | **Externa** | Monumentos y atracciones con nombre, URL y dirección; misma lógica de enriquecimiento que museos. |

En este proyecto no se utilizan fuentes internas propias (ERP, CRM, etc.); todas son externas o de datos abiertos.

### 5.3 Relación: preguntas de negocio ↔ fuentes ↔ modelos del pipeline

| # | Pregunta de negocio | Fuente(s) principal(es) | Modelo(s) dbt que la responden |
|---|---------------------|--------------------------|---------------------------------|
| 1 | Precio promedio por barrio y distrito | AB_NYC; BCRA (opcional, para ARS) | `dm_listings_by_location` |
| 2 | Tipo de habitación más ofrecido y mayor revenue estimado | AB_NYC | `dm_listings_by_room_type` |
| 3 | Anfitriones con más propiedades y variación de precios | AB_NYC | `dm_listings_by_host` |
| 4 | Diferencias de disponibilidad anual entre barrios y tipos | AB_NYC | `dm_listings_by_location`, `dm_listings` |
| 5 | Evolución de reseñas por mes por distrito | AB_NYC | `dm_listings`, `int_listings_with_metrics` |
| 6 | Barrios con mayor concentración de alojamientos | AB_NYC | `dm_listings_by_location` |
| 7 | Distribución de precios y outliers | AB_NYC | `dm_listings` |
| 8 | Relación disponibilidad anual vs reseñas (proxy ocupación) | AB_NYC | `dm_listings` |

### 5.4 Relevancia y valor analítico de las fuentes

| Fuente | Relevancia para las preguntas de negocio | Valor analítico |
|--------|------------------------------------------|-----------------|
| **AB_NYC** | **Alta.** Contiene los atributos necesarios para todas las preguntas: precio, barrio, distrito, tipo de habitación, anfitrión, disponibilidad, reseñas y fechas. Es la base de los data marts. | Permite análisis de oferta, precios, concentración geográfica, comportamiento de anfitriones y tendencias temporales. Es un dataset de referencia para el dominio. |
| **API BCRA** | **Media.** No es necesaria para las preguntas 2–8; sí para enriquecer precios en ARS y reportes en moneda local. | Aporta contexto para usuarios que piensan en ARS y para comparaciones internacionales. |
| **Museos y atracciones (web scraping)** | **Media.** No son el eje de las 8 preguntas, pero enriquecen `dm_listings` con `distance_to_attraction`. | Permiten análisis de proximidad a puntos de interés (turismo, ubicación) y posibles extensiones (valoración por cercanía a museos). |

### 5.5 Solidez y confiabilidad para responder las preguntas

- **AB_NYC:** Dataset público ampliamente usado, con esquema estable. Las preguntas 1–8 se responden con los modelos gold. La limpieza en `stg_listings` (p. ej. `price > 0`) mejora la confiabilidad de promedios y agregaciones.
- **BCRA:** Fuente oficial. La integración en `int_listings_with_metrics` y `dm_listings` es coherente; la actualización diaria del pipeline mantiene cotizaciones recientes.
- **Museos y atracciones:** Dependen de la estructura HTML de nuevayork.net. La geocodificación y el cálculo de distancias pueden tener imprecisiones; el valor es sobre todo comparativo y de tendencia, no de precisión absoluta.

En conjunto, las fuentes y los modelos permiten responder las preguntas planteadas con un nivel de solidez adecuado para análisis estratégico y exploratorio; para uso productivo a largo plazo se recomendaría monitorear cambios en las fuentes y en la estructura de las páginas scrapeadas.
