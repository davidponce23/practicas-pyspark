from pyspark.sql import SparkSession
from pyspark.sql.functions import col, upper, trim, sum as _sum, count, round as _round

def crear_sesion_spark() -> SparkSession:
    """Inicializa la sesión de Spark con optimización adaptativa (AQE)."""
    return SparkSession.builder \
        .appName("ETL_Arquitectura_Medallon_Ventas") \
        .config("spark.sql.adaptive.enabled", "true") \
        .getOrCreate()

def procesar_bronce_a_plata(spark: SparkSession, ruta_bronce: str, ruta_plata: str) -> None:
    """Lee datos crudos, limpia nulos/duplicados y guarda en formato Parquet."""
    df_bronce = spark.read.csv(ruta_bronce, header=True, inferSchema=True)

    df_plata = df_bronce \
        .dropDuplicates(["id_venta"]) \
        .dropna(subset=["cliente", "producto"]) \
        .fillna({"monto": 0.0}) \
        .withColumn("pais", upper(trim(col("pais"))))

    df_plata.write.mode("overwrite").parquet(ruta_plata)

def procesar_plata_a_oro(spark: SparkSession, ruta_plata: str, ruta_oro: str) -> None:
    """Calcula métricas agregadas de negocio listas para consumo analítico (BI)."""
    df_plata = spark.read.parquet(ruta_plata)

    df_oro = df_plata.groupBy("pais").agg(
        count("id_venta").alias("total_transacciones"),
        _round(_sum("monto"), 2).alias("ingresos_totales")
    )

    df_oro.write.mode("overwrite").partitionBy("pais").parquet(ruta_oro)

def main():
    spark = crear_sesion_spark()

    # Rutas del Data Lake (en la nube serían rutas s3://, abfss:// o gs://)
    RUTA_BRONCE = "datalake/bronce/ventas_crudas.csv"
    RUTA_PLATA = "datalake/plata/ventas_limpias"
    RUTA_ORO = "datalake/oro/resumen_ventas_pais"

    procesar_bronce_a_plata(spark, RUTA_BRONCE, RUTA_PLATA)
    procesar_plata_a_oro(spark, RUTA_PLATA, RUTA_ORO)

    print("Pipeline Medallón ejecutado con éxito.")
    spark.stop()

if __name__ == "__main__":
    main()
