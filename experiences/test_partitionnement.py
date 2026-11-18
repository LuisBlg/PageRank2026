
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ==========================================
# 1. CONFIGURATION
# ==========================================

NB_PARTITIONS = 8

spark = (
    SparkSession.builder
    .appName("Test partitionnement PageRank")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", NB_PARTITIONS)
    .config("spark.sql.adaptive.enabled", "false")
    .config("spark.sql.autoBroadcastJoinThreshold", "-1")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# AQE et broadcast désactivés uniquement
# pour rendre notre diagnostic plus lisible.

# ==========================================
# 2. PETIT EXTRAIT DE WIKIPEDIA
# ==========================================

liens = (
    spark.read.parquet("data/wiki/parquet10/liens")
    .limit(20000)
    .cache()
)

liens.count()

# Créer un tableau fictif des rangs
# pour tester uniquement la jointure
rangs = (
    liens
    .select(F.col("source").alias("page"))
    .distinct()
    .withColumn("rang", F.lit(1.0))
)

# ==========================================
# 3. JOINTURE SANS OPTIMISATION
# ==========================================

print("\n=== JOINTURE CLASSIQUE ===")

jointure_naive = liens.join(
    rangs,
    liens.source == rangs.page,
    "inner"
)

jointure_naive.explain(mode="formatted")

# ==========================================
# 4. PREPARER LE PARTITIONNEMENT
# ==========================================

liens_partitionnes = (
    liens
    .repartition(NB_PARTITIONS, "source")
    .cache()
)

# Même nom de clé et même partitionnement
rangs_partitionnes = (
    rangs
    .withColumnRenamed("page", "source")
    .repartition(NB_PARTITIONS, "source")
    .cache()
)

# Matérialiser les deux DataFrames
liens_partitionnes.count()
rangs_partitionnes.count()

# ==========================================
# 5. JOINTURE CO-PARTITIONNEE
# ==========================================

print("\n=== JOINTURE CO-PARTITIONNEE ===")

jointure_optimisee = liens_partitionnes.join(
    rangs_partitionnes,
    on="source",
    how="inner"
)

jointure_optimisee.explain(mode="formatted")

print("\nNombre de lignes jointes :",
      jointure_optimisee.count())

spark.stop()
