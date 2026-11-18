
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ==========================================
# 1. CONFIGURATION
# ==========================================

NB_PARTITIONS = 8
DAMPING = 0.85

spark = (
    SparkSession.builder
    .appName("Iteration complete PageRank")
    .master("local[2]")
    .config(
        "spark.sql.shuffle.partitions",
        str(NB_PARTITIONS)
    )
    .config("spark.sql.adaptive.enabled", "false")
    .config(
        "spark.sql.autoBroadcastJoinThreshold", "-1"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# ==========================================
# 2. CHARGER LES LIENS
# ==========================================

liens = (
    spark.read.parquet("data/wiki/parquet10/liens")
    .limit(20000)
    .cache()
)

nb_liens = liens.count()

# ==========================================
# 3. RECUPERER TOUTES LES PAGES
# ==========================================

pages = (
    liens.select("source")
    .union(
        liens.select(
            F.col("destination").alias("source")
        )
    )
    .distinct()
)

N = pages.count()

# Choisir une page ayant au moins un lien sortant
PAGE_DEPART = liens.agg(
    F.min("source").alias("id")
).first()["id"]

assert PAGE_DEPART is not None

print("Page de départ du PPR :", PAGE_DEPART)

print("Nombre de liens :", nb_liens)
print("Nombre de pages :", N)

# ==========================================
# 4. CALCULER LES DEGRES
# ==========================================

degres = (
    liens.groupBy("source")
    .agg(F.count("*").alias("degre"))
)

# Ajouter aussi les pages sans lien sortant
pages_degres = (
    pages
    .join(degres, on="source", how="left")
    .fillna({"degre": 0})
    .repartition(NB_PARTITIONS, "source")
    .cache()
)

pages_degres.count()

# ==========================================
# 5. PREPARER LES LIENS
# ==========================================

liens_prepares = (
    liens
    .join(degres, on="source", how="inner")
    .select("source", "destination", "degre")
    .repartition(NB_PARTITIONS, "source")
    .cache()
)

liens_prepares.count()


# ==========================================
# 6. INITIALISER LES RANGS
# ==========================================

ITERATIONS = 20

rangs = (
    pages_degres
    .select("source", "degre")
    .withColumn(
        "rang",
        F.when(
            F.col("source") == F.lit(PAGE_DEPART),
            F.lit(1.0)
        ).otherwise(F.lit(0.0))
    )
    .localCheckpoint(eager=True)
)

# ==========================================
# 7. BOUCLE PAGERANK
# ==========================================

for i in range(ITERATIONS):

    print(f"\n=== ITERATION {i + 1} ===")

    # A. Calculer la masse sans sortie
    masse_sans_sortie = (
        rangs
        .filter(F.col("degre") == 0)
        .agg(
            F.coalesce(
                F.sum("rang"),
                F.lit(0.0)
            ).alias("masse")
        )
        .first()["masse"]
    )

    print("Masse sans sortie :", masse_sans_sortie)

    # B. Distribuer les rangs par les liens
    contributions = (
        liens_prepares
        .join(
            rangs.select("source", "rang"),
            on="source",
            how="inner"
        )
        .select(
            F.col("destination").alias("source"),
            (
                F.col("rang") / F.col("degre")
            ).alias("contribution")
        )
        .groupBy("source")
        .agg(
            F.sum("contribution").alias("recu")
        )
    )
    
    # C. Calculer les nouveaux rangs PPR

    # Vecteur de personnalisation :
    # 1 pour la page de départ, 0 ailleurs
    v = F.when(
        F.col("source") == F.lit(PAGE_DEPART),
        F.lit(1.0)
    ).otherwise(F.lit(0.0))

    nouveaux_rangs = (
        pages_degres
        .join(
            contributions,
            on="source",
            how="left"
        )
        .select(
            "source",
            "degre",
            (
                F.lit(1 - DAMPING) * v
                + F.lit(DAMPING) * (
                    F.coalesce(
                        F.col("recu"),
                        F.lit(0.0)
                    )
                    + v * F.lit(masse_sans_sortie)
                )
            ).alias("rang")
        )
    )


    # D. Examiner les plans des deux premiers tours
    if i in (0, 1, ITERATIONS - 1):
        print(f"\n=== PLAN ITERATION {i + 1} ===")
        nouveaux_rangs.explain(mode="simple")

    # E. Couper la lignee
    rangs = nouveaux_rangs.localCheckpoint(eager=True)

    # F. Verifier la somme des rangs
    total = rangs.agg(
        F.sum("rang").alias("total")
    ).first()["total"]

    print(f"Somme des rangs : {total:.12f}")

    assert abs(total - 1.0) < 1e-7, (
        f"Somme incorrecte a l'iteration {i + 1}"
    )

# ==========================================
# 8. RESULTAT FINAL
# ==========================================

print("\n=== TOP 10 FINAL ===")

rangs.orderBy(
    F.desc("rang")
).show(10, truncate=False)

spark.stop()