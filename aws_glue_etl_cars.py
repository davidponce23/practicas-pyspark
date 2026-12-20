import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

# 1. Inicialización estándar de AWS Glue con PySpark
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# 2. Extract: Leer archivo crudo desde Amazon S3 (Capa Bronce)
ruta_bronce = "s3://datalake-pyspark-david-2026/bronce/cars.csv"
df_cars = spark.read.csv(ruta_bronce, header=True, sep=";", inferSchema=True)

# 3. Transform: Limpieza básica
df_limpio = df_cars.dropna(how="all")

# 4. Load: Guardar en formato Parquet comprimido en Amazon S3 (Capa Plata)
ruta_plata = "s3://datalake-pyspark-david-2026/plata/cars_limpio"
df_limpio.write.mode("overwrite").parquet(ruta_plata)

print("Proceso ETL en AWS Glue finalizado correctamente.")
job.commit()
