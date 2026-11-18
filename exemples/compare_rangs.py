
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ==========================================
# 1. DÉMARRER SPARK
# ==========================================

spark = (
    SparkSession.builder
    .appName("Comparaison PageRank et PPR")
    .master("local[2]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# ==========================================
# 2. CHARGER LES DEUX RÉSULTATS
# ==========================================

pr = (
    spark.read.parquet("resultats/pr")
    .withColumnRenamed("rang", "pr")
)

ppr = (
    spark.read.parquet("resultats/ppr")
    .withColumnRenamed("rang", "ppr")
)

# ==========================================
# 3. ASSOCIER LES DEUX SCORES
# ==========================================

comparaison = pr.join(
    ppr,
    on="page",
    how="inner"
)

# ==========================================
# 4. CALCULER LE RAPPORT PPR / PR
# ==========================================

comparaison = (
    comparaison
    .filter(F.col("pr") > 0)
    .withColumn(
        "rapport",
        F.col("ppr") / F.col("pr")
    )
)

# ==========================================
# 5. AFFICHER LES TROIS CLASSEMENTS
# ==========================================

print("\n=== TOP 20 PAGERANK CLASSIQUE ===")

comparaison.orderBy(
    F.desc("pr")
).select(
    "page", "pr"
).show(20, truncate=False)

print("\n=== TOP 20 PPR NANTES ===")

comparaison.orderBy(
    F.desc("ppr")
).select(
    "page", "ppr"
).show(20, truncate=False)

# ==========================================
# 6. FILTRER LES PPR TROP FAIBLES
# ==========================================

SEUIL_PPR = 1e-12

comparaison_filtree = comparaison.filter(
    F.col("ppr") >= SEUIL_PPR
)

print("\n=== TOP 20 RAPPORT PPR / PR ===")

comparaison_filtree.orderBy(
    F.desc("rapport")
).select(
    "page", "pr", "ppr", "rapport"
).show(20, truncate=False)

spark.stop()
