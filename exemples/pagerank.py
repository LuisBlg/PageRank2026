
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ==========================================
# 1. DÉMARRAGE DE SPARK
# ==========================================

spark = (
    SparkSession.builder
    .appName("PageRank classique")
    .master("local[2]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# ==========================================
# 2. CRÉATION DU GRAPHE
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

# Récupérer toutes les pages du graphe
pages = (
    liens.select(F.col("source").alias("page"))
    .union(
        liens.select(F.col("destination").alias("page"))
    )
    .distinct()
    .cache()
)

# Nombre total de pages
N = pages.count()

print(f"Nombre de pages : {N}")

# ==========================================
# 3. NOMBRE DE LIENS SORTANTS
# ==========================================

degres = (
    liens.groupBy("source")
    .agg(F.count("*").alias("degre"))
    .cache()
)

print("=== LIENS SORTANTS ===")
degres.show()

# ==========================================
# 4. INITIALISATION DES SCORES
# ==========================================

DAMPING = 0.85
ITERATIONS = 20

# Toutes les pages commencent à 1/N
rangs = pages.withColumn(
    "rang",
    F.lit(1.0 / N)
).localCheckpoint(eager=True)

# ==========================================
# 5. BOUCLE PAGERANK
# ==========================================

for i in range(ITERATIONS):

    # A. Trouver les pages sans lien sortant
    pages_avec_degres = rangs.join(
        degres,
        rangs.page == degres.source,
        "left"
    )

    # B. Somme des scores de ces pages
    masse_sans_sortie = (
        pages_avec_degres
        .filter(F.col("degre").isNull())
        .agg(
            F.coalesce(
                F.sum("rang"),
                F.lit(0.0)
            ).alias("masse")
        )
        .first()["masse"]
    )

    # C. Distribuer les scores via les liens
    contributions = (
        liens
        .join(
            rangs.withColumnRenamed("page", "source"),
            on="source",
            how="inner"
        )
        .join(degres, on="source", how="inner")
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

    # D. Calculer les nouveaux scores
    nouveaux_rangs = (
        pages
        .join(contributions, on="page", how="left")
        .select(
            "page",
            (
                F.lit((1 - DAMPING) / N)
                + F.lit(DAMPING) * (
                    F.coalesce(F.col("recu"), F.lit(0.0))
                    + F.lit(masse_sans_sortie / N)
                )
            ).alias("rang")
        )
    )

    # E. Enregistrer l'état de cette itération
    rangs = nouveaux_rangs.localCheckpoint(eager=True)

    # F. Vérifier la somme des scores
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
# 6. CLASSEMENT FINAL
# ==========================================

print("\n=== CLASSEMENT PAGERANK ===")

classement = rangs.orderBy(F.desc("rang"))
classement.show(truncate=False)

# Sauvegarder les scores PageRank
rangs.write.mode("overwrite").parquet("resultats/pr")

print("Scores PageRank enregistrés")

spark.stop()
