
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, LongType, StringType
)

spark = (
    SparkSession.builder
    .appName("Lecture Wikipedia 10 pourcent")
    .master("local[2]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# Décrire explicitement les quatre colonnes
schema = StructType([
    StructField("page_id_from", LongType()),
    StructField("page_title_from", StringType()),
    StructField("page_id_to", LongType()),
    StructField("page_title_to", StringType())
])

# Lire tous les morceaux TSV
donnees = (
    spark.read
    .option("sep", "\t")
    .schema(schema)
    .csv("data/wiki/10pct/part_*.tsv")
)

# Garder uniquement les liens avec des IDs valides
donnees = donnees.filter(
    F.col("page_id_from").isNotNull()
    & F.col("page_id_to").isNotNull()
)

print("=== PREMIERS LIENS ===")
donnees.show(5, truncate=False)

print("=== NOMBRE DE LIENS ===")
print(donnees.count())

print("=== LIENS CONCERNANT NANTES ===")
donnees.filter(
    (F.col("page_id_from") == 67453)
    | (F.col("page_id_to") == 67453)
).show(10, truncate=False)

print("=== NOMBRE DE FICHIERS LUS ===")
print(len(donnees.inputFiles()))

spark.stop()
