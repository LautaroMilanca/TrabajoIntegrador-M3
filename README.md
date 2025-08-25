# Primer avance: DISEÑO DE LA ARQUITECTURA

## Descripción general del pipeline ELT: Documento Técnico

###  Objetivo del Pipeline
El objetivo de este pipeline es diseñar una solución **escalable y gobernada en AWS** que permita integrar, transformar y analizar datos de alojamientos en la ciudad de Nueva York, basados en el dataset `Data/AB_NYC.csv`.  

La arquitectura propuesta implementa un **Data Lake en Amazon S3** con capas bien definidas (Raw, Refined, Curated), gobernado mediante **AWS Lake Formation** para asegurar trazabilidad, seguridad y descubrimiento de datos.  

Este diseño permitirá responder preguntas clave del negocio, crear dashboards interactivos y preparar la infraestructura para futuros modelos predictivos.


## Estructura del Pipeline ETLT



1. **Extract (Extracción)**  
   - Fuente: dataset `Data/AB_NYC.csv`.  
   - Método: script en Python con Pandas para validación inicial.  
   - Destino: `s3://datalake/raw/airbnb/AB_NYC.csv`.  

2. **Load (Carga a Data Lake – capa Raw)**  
   - Se cargan los datos sin transformaciones en el bucket S3 (capa Raw).  
   - Se preserva el formato CSV original para trazabilidad y auditoría.  

3. **Transform (Transformación)**  
   - Herramienta: dbt (Data Build Tool) ejecutado sobre Amazon Athena o Redshift.  
   - Acciones:  
     - Limpieza de nulos e inconsistencias.  
     - Conversión de tipos de datos.  
     - Creación de métricas derivadas (ej: categorías de precios, barrios populares).  
     - Modelado dimensional en capa Refined (Silver).  
   - Resultado: datasets optimizados en capa Curated (Gold).  

4. **Trust (Gobernanza y Catálogo)**  
   - Herramienta: AWS Lake Formation.  
   - Permite gestionar permisos, clasificar datos sensibles y mantener linaje de transformaciones.  

5. **Visualization (Consumo)**  
   - Herramienta: Power BI conectada vía Athena o Redshift Spectrum.  
   - Entrega dashboards interactivos con métricas clave.  


   ## Definición de Capas en el Data Lake

   ### 🔸 Raw (Bronze)  
- **Propósito**: almacenar los datos tal como llegan desde la fuente, sin procesar.  
- **Ejemplo**: `s3://datalake/raw/airbnb/AB_NYC.csv`  
- **Rol**: base de auditoría y punto de reproceso.  

### 🔸 Refined (Silver)  
- **Propósito**: contener datos limpios, validados y normalizados.  
- **Ejemplo**: `s3://datalake/silver/airbnb/` en formato Parquet.  
- **Rol**: base intermedia para análisis y modelado dimensional.  

### 🔸 Curated (Gold)  
- **Propósito**: ofrecer datasets optimizados y métricas de negocio.  
- **Ejemplo**: `s3://datalake/gold/airbnb/metrics/`  
- **Rol**: consumo por analistas, dashboards y reportes.  


## Justificación del Stack Tecnológico

| Herramienta | Rol en el Pipeline | Justificación |
|-------------|-------------------|---------------|
| **Amazon S3** | Almacenamiento Raw, Silver y Gold | Escalable, económico y flexible para cualquier tipo de datos. |
| **AWS Lake Formation** | Gobernanza y catálogo | Permite clasificar datos, gestionar permisos y capturar linaje. |
| **Python + Pandas** | Extracción inicial | Flexible para validar y cargar datos en el Data Lake. |
| **dbt + Athena/Redshift** | Transformación | Permiten transformar datos de forma modular, escalable y auditable. |
| **Apache Airflow** | Orquestación | Coordina pipelines complejos de forma tolerante a fallos. |
| **Power BI** | Consumo | Visualización accesible y potente para usuarios de negocio. |


## 🔍 Preguntas de Negocio Clave

1. ¿Cuáles son los barrios con mayor oferta de alojamientos?  
2. ¿Qué tipo de alojamiento tiene mayor disponibilidad y precio promedio?  
3. ¿Cómo varía la oferta según la ubicación geográfica?  
4. ¿Qué anfitriones tienen la mayor cantidad de publicaciones activas?  
5. ¿Cómo ha evolucionado la actividad de los alojamientos en función de reseñas?  


## Diagrama de arquitectura
![Diagrama del pipeline](./Extra/Diagrama.png)

# Segundo Avance: Ingesta de Datos con Airbyte

## Objetivo
Configurar **Airbyte Cloud (Free Tier)** para ingerir datos desde una **API pública** y cargarlos en la **capa Raw de S3** en **Parquet (Snappy)**, **particionado por fecha**.  
La API elegida es **WeatherAPI** (histórico diario) para **enriquecer el caso Airbnb NYC** con variables de clima (estacionalidad, lluvia/temperatura vs. precio y disponibilidad).



## Conexión 1 — API Pública: WeatherAPI (histórico)
- **Base URL**: `https://api.weatherapi.com/v1`
- **Endpoint**: `/history.json`
- **Parámetros**:
  - `key=<API_KEY>` 
  - `q=New York` 
  - `dt=YYYY-MM-DD` (un día por request en plan Free)
- **Sync mode**: Full Refresh | Append
- **Destino S3**: `raw/airbyte/api_public/weatherapi/` (Parquet + Snappy)
- **Particionado**: `{year}/{month}/{day}`

> **Notas plan Free**: histórico hasta ~7 días hacia atrás (una fecha por request). Para la evidencia del avance alcanza con 1–3 días.


## Estructura de archivos del Avance 2

Para documentar y asegurar reproducibilidad de la ingesta con **Airbyte + S3**, se agregó la siguiente estructura de carpetas al repositorio:

```
m3_avance2_repo/
 ├─ airbyte/
 │   ├─ destination_s3_config.json      # Export de configuración del destino S3 en Airbyte
 │   └─ api_weatherapi_connection.json  # Export de configuración de la conexión HTTP WeatherAPI → S3
 ├─ infra/
 │   └─ athena_create_tables.sql        # Script SQL para crear tablas externas en Athena sobre los Parquet
 ├─ docs/
 │   └─ screenshots/                    # Carpeta para capturas de pantalla de Airbyte y consola de S3
 └─ s3_structure.txt                    # Listado de rutas reales generadas en S3 como evidencia
```

### Descripción de cada archivo

- **`airbyte/destination_s3_config.json`**  
  Contiene la definición del destino en Airbyte: bucket S3, formato Parquet, compresión Snappy y patrón de particionado por fecha.  
  → Permite reproducir fácilmente el destino en otro entorno.

- **`airbyte/api_weatherapi_connection.json`**  
  Configuración de la fuente HTTP (WeatherAPI) y su conexión hacia S3 Raw.  
  → Incluye endpoint, parámetros (`key`, `q`, `dt`) y ruta en el bucket.

- **`infra/athena_create_tables.sql`**  
  Script de definición de tabla externa en Athena para consultar los archivos Parquet almacenados en S3.  
  → Sirve para validar la ingesta (conteo de registros, particiones, consultas exploratorias).

- **`s3_structure.txt`**  
  Listado de las rutas efectivas de archivos generados en el bucket tras ejecutar las sincronizaciones en Airbyte.  
  → Evidencia tangible de que la ingesta funcionó y de la estructura de particionado.

- **`docs/screenshots/`**  
  Carpeta destinada a guardar capturas de pantalla de:  
  - Configuración del destino S3 en Airbyte.  
  - Configuración de la fuente WeatherAPI.  
  - Ejecuciones exitosas de sincronización.  
  - Archivos visibles en la consola de S3.  
  - Resultados de validación en Athena.  

## En conclusion avance 2.
Este avance deja operativo un flujo de ingesta **HTTP → S3 Raw/Parquet** que añade variables de **clima diario de NYC** al Data Lake para su posterior cruce con métricas de Airbnb (estacionalidad, lluvia/temperatura).

# Tercer Avance: Procesamiento de Datos con PySpark

## Objetivo
Procesar los datos en la **capa Raw** utilizando **PySpark**, aplicando transformaciones y optimizaciones para generar:
- **Capa Silver**: datos limpios y normalizados.  
- **Capa Gold**: métricas de negocio enriquecidas con datos de clima.  

---

## Entradas (Raw)
- `s3://Modulo3_LautaroMilanca/raw/airbnb/AB_NYC.csv`  
- `s3://Modulo3_LautaroMilanca/raw/airbyte/api_public/weatherapi/weather_history/...` 
---

## Transformaciones realizadas

### Silver
- **Airbnb**:  
  - Conversión de tipos (precio, lat/lon, fechas).  
  - Limpieza de nulos en campos críticos (`neighbourhood_group`, `room_type`, `price`).  
  - Normalización de fecha de última reseña.  

- **Weather**:  
  - Selección de variables diarias (`avgtemp_c`, `totalprecip_mm`, `avghumidity`).  
  - Flatten de estructura anidada en JSON → tabla plana por día.  

###  Gold
- Join entre Airbnb y Weather por fecha (`last_review_date ≈ date`).  
- Cálculo de métricas agregadas por **borough (`neighbourhood_group`)** y **tipo de habitación (`room_type`)**:
  - Precio promedio (`avg_price`).  
  - Cantidad de listings (`listing_count`).  
  - Número de neighbourhoods distintos (`neigh_count`).  
  - Clima promedio asociado (temperatura, precipitación, humedad).  

---

## Optimización aplicada
- **Adaptive Query Execution** (`spark.sql.adaptive.enabled=true`).  
- **Broadcast join** para dataset de clima (lookup pequeño).  
- **Repartition** por claves de consumo (`neighbourhood_group`, `room_type`).  
- **Cache** en resultados intermedios (Airbnb limpio y clima por día).  

---

##  Ejecución del Job
El script principal está en `spark/jobs/transform_airbnb.py`.  
Para correrlo:

```bash
export S3_BUCKET=Modulo3_LautaroMilanca
bash spark/submit.sh
```

> Requisitos: `spark-submit` con soporte `s3a://` y paquete `hadoop-aws` (Databricks, EMR o Spark local configurado).

---

##  Salidas en S3

### Silver
- `s3://Modulo3_LautaroMilanca/silver/airbnb/airbnb_silver/` (partición: `neighbourhood_group`)  
- `s3://Modulo3_LautaroMilanca/silver/weather/weather_day/` (partición: `date`)  

### Gold
- `s3://Modulo3_LautaroMilanca/gold/airbnb/metrics_by_group_room_date/` (particiones: `neighbourhood_group`, `room_type`)  

---

## Validación con Athena
Se incluyen scripts en `/infra/athena_silver_gold.sql` para crear tablas externas:

```sql
SELECT * FROM silver.airbnb_silver LIMIT 10;
SELECT date, avg_price, avgtemp_c, listing_count
FROM gold.metrics_by_group_room_date
ORDER BY date DESC
LIMIT 20;
```

> Validar conteos y particiones para confirmar que la escritura de Silver y Gold fue correcta.

---

## Estructura de archivos del Avance 3.

```
m3_avance3/
 ├─ spark/
 │   ├─ jobs/
 │   │   └─ transform_airbnb.py          # Script PySpark principal (Raw → Silver & Gold)
 │   ├─ conf/
 │   │   └─ spark-defaults.conf          # Configuración de Spark optimizada
 │   └─ submit.sh                        # Script helper para ejecutar spark-submit
 ├─ infra/
     └─ athena_silver_gold.sql           # Queries para crear tablas externas Silver & Gold en 
```

---

## En conclusion avance 3.
Podemos asegurar que:
- Datos limpios y consistentes en Silver.  
- Métricas de negocio enriquecidas con clima en Gold.  
- Procesamiento eficiente gracias a Spark (optimizaciones AQE, broadcast, particiones).  

# Cuarto Avance: Orquestación con Airflow

## Objetivo
Automatizar y conectar todas las etapas del pipeline desplegando **Apache Airflow** en la nube.  
Se orquesta la ejecución de ingesta, transformación y carga de datos con manejo de errores y alertas.  
Además, se implementa **CI/CD** con GitHub Actions para asegurar calidad y trazabilidad del desarrollo.

---

## Tareas principales del Avance 4
1. **Provisionar Airflow en EC2 Free Tier** usando Docker Compose, asegurando acceso seguro con IAM y Security Groups.  
2. **Crear el DAG principal** que:  
   - Dispare los conectores de Airbyte (API Weather y Postgres público) → **S3 Raw**.  
   - Ejecute jobs de PySpark (Avance 3) → **Silver/Gold**.  
   - Copie/mueva datos transformados a la capa Gold con formato Parquet y particionado.  
3. **Configurar dependencias, reintentos y notificaciones** (Slack o Email).  
4. **Pruebas de orquestación**: ejecución manual y programada (cron), verificación de estados, tiempos y consistencia.  
---

## Arquitectura operativa
- **Airflow (webserver + scheduler)** desplegado en EC2 con Docker Compose.  
- **Conexiones Airflow**:  
  - `aws_default`: para acceso a S3.  
  - `airbyte_conn`: para lanzar ingestas desde Airbyte Cloud (o curl si se usa API).  
  - `spark_default`: para ejecutar `spark-submit` (local, EMR o Databricks).  
- **Almacenamiento**: S3 con capas Raw → Silver → Gold.

---

## DAG principal
- `ingest_api_weather` → Airbyte WeatherAPI → S3 Raw.  
- `ingest_pg_public` → Airbyte Postgres público → S3 Raw.  
- `spark_silver_gold` → PySpark job (`transform_airbnb.py`) → Silver/Gold.  
- `publish_gold` → Validación particiones Gold.  
- `notify_success` / `notify_failure` → Alertas.  

Dependencias:  
`ingest_api_weather & ingest_pg_public >> spark_silver_gold >> publish_gold >> notify_success/notify_failure`

---

## Ejecución
- **Manual**: Trigger DAG en UI de Airflow.  
- **Programada**: cron (`0 2 * * *` → todos los días 02:00 AM).  
- **Validez**: revisar Gantt, logs de tareas, Task Duration, consultas en Athena.  

---


## Estructura de archivos del Avance 4.

```
airflow/
 ├─ dags/
 │  └─ m3_pipeline.py            # DAG principal
 ├─ docker-compose.yml           # Despliegue de Airflow en EC2
 ├─ .env.example                 # Variables de entorno (AIRFLOW_UID, tokens, etc.)
 └─ requirements.txt             # Dependencias extra (slack_sdk, boto3, etc.)



