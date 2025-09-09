from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.functions import broadcast
from pyspark.sql.types import StructType, StructField, IntegerType, LongType

# Crear sesión de Spark
spark = SparkSession.builder \
    .appName("Top10ModelosCostosos") \
    .getOrCreate()

# ============================
# 1. Cargar datos
# ============================
schema = StructType([ \
                     StructField("id_modelo", IntegerType(), True), \
                     StructField("id_marca", IntegerType(), True), \
                     StructField("precio_vehiculo", LongType(), True)])

# Load up vehicle models as dataframe
guiavalores = spark.read.option("sep", ",").schema(schema).csv("Data/guiavalores/guiavalores.csv")

marcas = spark.read.csv("Data/guiavalores/marcas.csv", header=True, inferSchema=True)

# ============================
# 2. Broadcast de marcas
# ============================
marcas_broadcast = broadcast(marcas)

# ============================
# 3. Join con marcas
# ============================
df = guiavalores.join( marcas_broadcast, guiavalores["id_marca"] == marcas["id_marca"], "inner")

# ============================
# 4. Selección de columnas y Top 10
# ============================
top10 = df.select(df.nombre_marca.alias("marca"), df.id_modelo.alias("modelo"), df.precio_vehiculo.cast("double").alias("valor")).orderBy(F.desc("valor")).limit(10)


# ============================
# 5. Mostrar resultado
# ============================
top10.show(truncate=False)
