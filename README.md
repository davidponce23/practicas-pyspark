# Pipeline ETL con PySpark, Arquitectura Medallón y AWS

Repositorio de ingeniería de datos con flujos de procesamiento distribuido desarrollados en **Apache Spark (PySpark)**, abarcando desde la exploración en notebooks hasta la implementación en la nube de **Amazon Web Services (AWS)**.

## Arquitectura en la Nube (AWS End-to-End)
El flujo implementa una **Arquitectura Medallón** completamente serverless sobre AWS:
1. **Almacenamiento (Amazon S3):** Data Lake estructurado en zonas (`bronce/`, `plata/`, `oro/`) con permisos de acceso gestionados mediante **AWS IAM**.
2. **Procesamiento ETL (AWS Glue):** Ejecución distribuida en PySpark (`aws_glue_etl_cars.py`) que ingesta archivos CSV crudos desde `bronce/`, aplica reglas de limpieza y escribe en formato columnar **Parquet** (compresión Snappy) hacia `plata/`.
3. **Catalogación y Consulta SQL (Glue Crawler + Amazon Athena):** Descubrimiento automático de esquemas en el Data Catalog y consultas analíticas SQL serverless listas para consumo en herramientas de BI.

## Estructura del Repositorio
* `aws_glue_etl_cars.py`: Job ETL productivo ejecutado en AWS Glue (S3 Bronce -> S3 Plata).
* `pipeline_medallon.py`: Script modularizado en Python con optimización adaptativa (AQE) y particionamiento.
* `etl_cars.py`: Script base estructurado de extracción, limpieza y exportación a Parquet.
* `04_arquitectura_medallon.ipynb` & `05_arqmed_ventas.ipynb`: Laboratorios prácticos de Arquitectura Medallón.
* `PySpark.ipynb` & `operadores.ipynb`: Fundamentos de SparkSession, filtros y transformaciones.

## Stack Tecnológico
* **Lenguaje y Motor:** Python 3, PySpark (Spark SQL / DataFrames)
* **Cloud (AWS):** Amazon S3, AWS Glue (ETL Jobs & Crawlers), Amazon Athena, AWS IAM
* **Almacenamiento:** Formato columnar Parquet (Snappy)
* **Control de versiones:** Git & GitHub (flujo basado en ramas y Pull Requests)
