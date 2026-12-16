# ==========================================
# 1. Importaciones y Sesion de Spark
# ==========================================
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

def main():
    spark = SparkSession.builder \
        .appName("ETL_Cars_Demo") \
        .getOrCreate()

    # ==========================================
    # 2. Carga de Datos (Extract)
    # ==========================================
    # En un entorno real, aqui iria la ruta de la nube (ej. s3://bucket/cars.csv)
    ruta_entrada = "cars.csv"
    df_cars = spark.read.csv(ruta_entrada, header=True, sep=";", inferSchema=True)

    # ==========================================
    # 3. Transformacion (Transform)
    # ==========================================
    # Eliminamos filas completamente vacias como buena practica
    df_limpio = df_cars.dropna(how="all")

    # ==========================================
    # 4. Escritura Optimizada (Load)
    # ==========================================
    # En Big Data se guarda en Parquet en lugar de CSV
    ruta_salida = "output/cars_procesado.parquet"
    df_limpio.write.mode("overwrite").parquet(ruta_salida)

    print("Proceso ETL finalizado correctamente.")
    spark.stop()

if __name__ == "__main__":
    main()
