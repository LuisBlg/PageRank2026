
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ==========================================
# 1. DÉMARRER SPARK
# ==========================================

spark = (
    SparkSession.builder
    .appName("PageRank personnalise Nantes")
    .master("local[2]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# ==========================================
# 2. NOTRE GRAPHE
# ==========================================

liens = spark.createDataFrame([
    ("Nantes", "France"),
    ("Nantes", "Loire"),
    ("Nantes", "Rennes"),
    ("France", "Loire"),
    ("Loire", "Nantes"),
    ("Angers", "Loire"),
    ("Bretagne", "Loire")
], ["source", "destination"])

# Toutes les pages (sources et destinations)
pages = (
    liens.select(F.col("source").alias("page"))
    .union(
        liens.select(F.col("destination").alias("page"))
    )
    .distinct()
    .cache()
)

N = pages.count()
print(f"Nombre de pages : {N}")

# Nombre de liens sortants de chaque page
degres = (
    liens.groupBy("source")
    .agg(F.count("*").alias("degre"))
    .cache()
)

# ==========================================
# 3. PERSONNALISATION SUR NANTES
# ==========================================

PAGE_DEPART = "Nantes"
DAMPING = 0.85
ITERATIONS = 20

# Vecteur de personnalisation :
# Nantes = 1, toutes les autres pages = 0

teleportation = pages.withColumn(
    "v",
    F.when(
        F.col("page") == PAGE_DEPART, 1.0
    ).otherwise(0.0)
)

# Les rangs commencent avec les valeurs de v
rangs = (
    teleportation
    .select("page", F.col("v").alias("rang"))
    .localCheckpoint(eager=True)
)

print("=== SCORES INITIAUX ===")
rangs.orderBy("page").show()

# ==========================================
# 4. LES 20 ITÉRATIONS
# ==========================================

for i in range(ITERATIONS):

    # A. Trouver la masse des pages sans sortie
    avec_degres = rangs.join(
        degres,
        rangs.page == degres.source,
        "left"
    )

    masse_sans_sortie = (
        avec_degres
        .filter(F.col("degre").isNull())
        .agg(
            F.coalesce(
                F.sum("rang"),
                F.lit(0.0)
            ).alias("masse")
        )
        .first()["masse"]
    )

    # B. Distribuer le rang via les liens
    contributions = (
        liens
        .join(
            rangs.withColumnRenamed("page", "source"),
            on="source",
            how="inner"
        )
        .join(
            degres,
            on="source",
            how="inner"
        )
        .withColumn(
            "contribution",
            F.col("rang") / F.col("degre")
        )
        .groupBy("destination")
        .agg(
            F.sum("contribution").alias("recu")
        )
        .withColumnRenamed("destination", "page")
    )

    # C. Calculer les nouveaux rangs
    nouveaux_rangs = (
        teleportation
        .join(contributions, on="page", how="left")
        .select(
            "page",
            (
                (1 - DAMPING) * F.col("v")
                + DAMPING * (
                    F.coalesce(
                        F.col("recu"), F.lit(0.0)
                    )
                    + F.col("v") * F.lit(masse_sans_sortie)
                )
            ).alias("rang")
        )
    )

    # D. Couper la lignée entre deux itérations
    rangs = nouveaux_rangs.localCheckpoint(eager=True)

    # E. Vérifier que la somme vaut 1
    total = rangs.agg(
        F.sum("rang").alias("total")
    ).first()["total"]

    print(
        f"Itération {i + 1:2d} "
        f"| somme des rangs = {total:.8f}"
    )

    assert abs(total - 1.0) < 1e-7, (
        "Erreur : la somme des rangs n'est pas 1"
    )

# ==========================================
# 5. CLASSEMENT FINAL
# ==========================================

print("\n=== CLASSEMENT PPR DEPUIS NANTES ===")

classement = rangs.orderBy(F.desc("rang"))
classement.show(truncate=False)

# Sauvegarder les scores PPR
rangs.write.mode("overwrite").parquet("resultats/ppr")

print("Scores PPR enregistrés")

spark.stop()
