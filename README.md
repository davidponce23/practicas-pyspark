# Pipeline ETL con PySpark y Arquitectura Medallón

Repositorio de ingeniería de datos con flujos de procesamiento distribuido desarrollados en **Apache Spark (PySpark)**, abarcando desde la exploración en notebooks hasta scripts modularizados listos para producción.

## Arquitectura del Proyecto (Medallion Architecture)
El pipeline principal organiza el flujo de datos en tres capas progresivas de calidad:
1. **Capa Bronce (`bronce/`):** Ingesta de archivos crudos en formato CSV en modo solo lectura, preservando la fuente original sin alteraciones.
2. **Capa Plata (`plata/`):** Limpieza de registros duplicados, gestión de valores nulos (`dropna`, `fillna`), estandarización de texto y almacenamiento columnar optimizado en **Parquet**.
3. **Capa Oro (`oro/`):** Tablas agregadas con métricas de negocio particionadas por país (`partitionBy`), listas para herramientas de BI o analítica.

## Estructura del Repositorio
* `pipeline_medallon.py`: Script principal modularizado en Python para entornos productivos.
* `etl_cars.py`: Script estructurado de extracción, limpieza básica y exportación a Parquet.
* `04_arquitectura_medallon.ipynb`: Laboratorio práctico aplicado a consolidación crediticia.
* `05_arqmed_ventas.ipynb`: Desarrollo exploratorio y pruebas de generación de directorios Parquet.
* `PySpark.ipynb` & `operadores.ipynb`: Fundamentos de SparkSession, filtros y transformaciones.

## Stack Tecnológico
* **Procesamiento:** Python 3, PySpark (Spark SQL / DataFrames)
* **Almacenamiento:** Formato columnar Parquet
* **Control de versiones:** Git & GitHub (flujo basado en ramas y Pull Requests)
