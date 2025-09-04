from pyspark.sql import SparkSession
from pyspark.sql import functions as func
from pyspark.sql.types import StructType, StructField, IntegerType, LongType

spark = SparkSession.builder.appName("VehicleModels").getOrCreate()

# Create schema when reading guiadevalores.csv
schema = StructType([ \
                     StructField("id_modelo", IntegerType(), True), \
                     StructField("id_marca", IntegerType(), True), \
                     StructField("precio_vehiculo", LongType(), True)])

# Load up vehicle models as dataframe
brandsDF = spark.read.option("sep", ",").schema(schema).csv("Data/guiavalores/guiavalores.csv")

# Some SQL-style magic to sort all items by precio_vehiculo in one line!
modelsSorted = brandsDF.sort("precio_vehiculo")

# Grab the top 10
modelsSorted.show(10)

# Stop the session
spark.stop()