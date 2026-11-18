
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, LongType, StringType
)

# ==========================================
# 1. DÉMARRER SPARK
# ==========================================

spark = (
    SparkSession.builder
    .appName("Preparation graphe Wikipedia")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "16")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# ==========================================
# 2. CHARGER LES DONNEES
# ==========================================

schema = StructType([
    StructField("page_id_from", LongType()),
    StructField("page_title_from", StringType()),
    StructField("page_id_to", LongType()),
    StructField("page_title_to", StringType())
])

donnees = (
    spark.read
    .option("sep", "\t")
    .schema(schema)
    .csv("data/wiki/10pct/part_*.tsv")
)

# ==========================================
# 3. PREPARER LES LIENS
# ==========================================

liens = (
    donnees
    .select(
        F.col("page_id_from").alias("source"),
        F.col("page_id_to").alias("destination")
    )
    .filter(
        F.col("source").isNotNull()
        & F.col("destination").isNotNull()
    )
)

liens.write.mode("overwrite").parquet(
    "data/wiki/parquet10/liens"
)

print("Liens sauvegardes !")

# Relire la version Parquet
liens = spark.read.parquet(
    "data/wiki/parquet10/liens"
)

# ==========================================
# 4. PREPARER TOUTES LES PAGES
# ==========================================

pages = (
    liens.select(F.col("source").alias("page"))
    .union(
        liens.select(F.col("destination").alias("page"))
    )
    .distinct()
)

pages.write.mode("overwrite").parquet(
    "data/wiki/parquet10/pages"
)

print("Pages sauvegardees !")

# ==========================================
# 5. PREPARER LES DEGRES SORTANTS
# ==========================================

degres = (
    liens.groupBy("source")
    .agg(F.count("*").alias("degre"))
)

degres.write.mode("overwrite").parquet(
    "data/wiki/parquet10/degres"
)

print("Degres sauvegardes !")

# ==========================================
# 6. VERIFIER LES RESULTATS
# ==========================================

liens = spark.read.parquet(
    "data/wiki/parquet10/liens"
)

pages = spark.read.parquet(
    "data/wiki/parquet10/pages"
)

degres = spark.read.parquet(
    "data/wiki/parquet10/degres"
)

print("\n=== VERIFICATIONS ===")

print("Nombre de liens :", liens.count())
print("Nombre de pages :", pages.count())
print("Pages avec liens sortants :", degres.count())

# Nantes doit exister dans notre graphe
nantes = pages.filter(F.col("page") == 67453).count()

print("Nantes presente :", nantes == 1)

assert nantes == 1, "Nantes absente du graphe !"

spark.stop()
