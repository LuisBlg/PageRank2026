
import argparse
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark import StorageLevel


# ==========================================
# 1. PARAMETRES
# ==========================================

parser = argparse.ArgumentParser()

parser.add_argument(
    "--mode",
    choices=["pr", "ppr"],
    required=True
)

parser.add_argument(
    "--iterations",
    type=int,
    default=1
)

parser.add_argument(
    "--partitions",
    type=int,
    default=32
)

parser.add_argument(
    "--show-plan",
    action="store_true",
    help="affiche les plans de la premiere et de la derniere iteration"
)

parser.add_argument(
    "--input",
    default="data/wiki/parquet10",
    help="dossier contenant liens/, pages/ et degres/ (local, HDFS...)"
)

parser.add_argument(
    "--output",
    default=None,
    help="dossier Parquet de sortie des rangs finaux (page, rang)"
)

parser.add_argument(
    "--aqe",
    action="store_true",
    help="active l'Adaptive Query Execution (desactivee par defaut)"
)

args = parser.parse_args()

assert args.iterations > 0
assert args.partitions > 0

DAMPING = 0.85
NANTES = 67453
ID_PUITS = -1

DOSSIER = args.input

# ==========================================
# 2. DEMARRER SPARK
# ==========================================

spark = (
    SparkSession.builder
    .appName(f"Wikipedia PageRank {args.mode}")
    .config(
        "spark.sql.shuffle.partitions",
        str(args.partitions)
    )
    .config(
        "spark.sql.adaptive.enabled",
        "true" if args.aqe else "false"
    )
    .config(
        "spark.sql.autoBroadcastJoinThreshold",
        "-1"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("\n=== CONFIGURATION ===")
print("Algorithme :", args.mode)
print("Iterations :", args.iterations)
print("Partitions :", args.partitions)
print("Entree :", args.input)
print("Sortie :", args.output)
print("AQE :", args.aqe)
print("Spark :", spark.version)

# ==========================================
# 3. CHARGER ET PREPARER LE GRAPHE
# ==========================================

debut_preparation = time.perf_counter()

liens = spark.read.parquet(f"{DOSSIER}/liens")

pages = (
    spark.read.parquet(f"{DOSSIER}/pages")
    .withColumnRenamed("page", "source")
)

degres = spark.read.parquet(f"{DOSSIER}/degres")

# Toutes les pages, y compris celles
# qui ne possedent aucun lien sortant
pages_degres = (
    pages
    .join(degres, on="source", how="left")
    .fillna({"degre": 0})
    .repartition(args.partitions, "source")
    .persist(StorageLevel.MEMORY_AND_DISK)
)

N = pages_degres.count()

print("Nombre de pages :", N)

# Chaque lien possede directement
# le degre de sa page source
liens_prepares = (
    liens
    .join(degres, on="source", how="inner")
    .select("source", "destination", "degre")
    .repartition(args.partitions, "source")
    .persist(StorageLevel.MEMORY_AND_DISK)
)

nb_liens = liens_prepares.count()

print("Nombre de liens :", nb_liens)

if args.mode == "ppr":
    nantes_presente = (
        pages_degres
        .filter(F.col("source") == NANTES)
        .limit(1)
        .count() > 0
    )

    assert nantes_presente, "Nantes absente du graphe"

# ==========================================
# 4. INITIALISER LES RANGS
# ==========================================

if args.mode == "pr":
    rang_initial = F.lit(1.0 / N)
else:
    rang_initial = F.when(
        F.col("source") == NANTES,
        F.lit(1.0)
    ).otherwise(F.lit(0.0))

rangs = (
    pages_degres
    .select("source", "degre")
    .withColumn("rang", rang_initial)
    .localCheckpoint(eager=True)
)

temps_preparation = time.perf_counter() - debut_preparation

print(f"Preparation : {temps_preparation:.2f} s")

# ==========================================
# 5. BOUCLE PAGERANK / PPR
# ==========================================

debut_iterations = time.perf_counter()

for i in range(args.iterations):

    print(f"\n=== ITERATION {i + 1} ===")

    debut_tour = time.perf_counter()

    anciens_rangs = rangs

    afficher_plan = args.show_plan and (
        i == 0 or i == args.iterations - 1
    )

    # A. Contributions envoyees par les liens
    contributions_liens = (
        liens_prepares
        .join(
            anciens_rangs.select("source", "rang"),
            on="source",
            how="inner"
        )
        .select(
            F.col("destination").alias("source"),
            (
                F.col("rang") / F.col("degre")
            ).alias("contribution")
        )
    )

    # B. Contributions des pages sans sortie
    contributions_puits = (
        anciens_rangs
        .filter(F.col("degre") == 0)
        .select(
            F.lit(ID_PUITS).cast("long").alias("source"),
            F.col("rang").alias("contribution")
        )
    )

    # C. Une aggregation commune
    contributions_recues = (
        contributions_liens
        .unionByName(contributions_puits)
        .groupBy("source")
        .agg(
            F.sum("contribution").alias("recu")
        )
    )

    if afficher_plan:
        print(f"\n=== PLAN AGREGATION (iteration {i + 1}) ===")
        contributions_recues.explain(mode="simple")

    # Materialiser et couper la lignee
    contributions_recues = (
        contributions_recues.localCheckpoint(eager=True)
    )

    # D. Extraire la masse sans sortie
    ligne_puits = (
        contributions_recues
        .filter(F.col("source") == ID_PUITS)
        .select("recu")
        .first()
    )

    masse_sans_sortie = (
        float(ligne_puits["recu"])
        if ligne_puits is not None
        else 0.0
    )

    print("Masse sans sortie :", masse_sans_sortie)

    # E. Contributions des vraies pages
    contributions_pages = (
        contributions_recues
        .filter(F.col("source") != ID_PUITS)
    )

    # F. Vecteur de teleportation
    if args.mode == "pr":
        v = F.lit(1.0 / N)
    else:
        v = F.when(
            F.col("source") == NANTES,
            F.lit(1.0)
        ).otherwise(F.lit(0.0))

    # G. Nouvelle formule
    nouveaux_rangs = (
        pages_degres
        .join(
            contributions_pages,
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

    if afficher_plan:
        print(f"\n=== PLAN MISE A JOUR (iteration {i + 1}) ===")
        nouveaux_rangs.explain(mode="simple")

    # H. Sauvegarder les nouveaux rangs
    rangs = nouveaux_rangs.localCheckpoint(eager=True)

    # Les anciens resultats ne servent plus
    anciens_rangs.unpersist(blocking=True)
    contributions_recues.unpersist(blocking=True)

    # I. Verifier la somme
    total = rangs.agg(
        F.sum("rang").alias("total")
    ).first()["total"]

    print(f"Somme des rangs : {total:.12f}")
    derniere_somme = total

    assert abs(total - 1.0) < 1e-7, (
        f"Somme incorrecte a l'iteration {i + 1}"
    )

    temps_tour = time.perf_counter() - debut_tour

    print(f"Duree iteration : {temps_tour:.2f} s")

# ==========================================
# 6. RESULTATS
# ==========================================

temps_iterations = time.perf_counter() - debut_iterations

print("\n=== BILAN ===")
print("Algorithme :", args.mode)
print("Nombre d'iterations :", args.iterations)
print(f"Temps preparation : {temps_preparation:.2f} s")
print(f"Temps iterations : {temps_iterations:.2f} s")

print("\n=== TOP 10 ===")

rangs.orderBy(
    F.desc("rang"),
    F.asc("source")
).show(10, truncate=False)

# Sauvegarde des rangs finaux (une ligne par page)
if args.output:
    debut_ecriture = time.perf_counter()

    (
        rangs
        .select(F.col("source").alias("page"), F.col("rang"))
        .write.mode("overwrite")
        .parquet(args.output)
    )

    print(
        f"Rangs ecrits dans {args.output} "
        f"({time.perf_counter() - debut_ecriture:.2f} s)"
    )

# Ligne facile a extraire des logs pour le tableau de benchmark
try:
    nb_executors = (
        spark.sparkContext._jsc.sc()
        .getExecutorMemoryStatus().size() - 1
    )
except Exception:
    nb_executors = -1

print(
    "RESULTAT;"
    f"mode={args.mode};iterations={args.iterations};"
    f"partitions={args.partitions};aqe={args.aqe};"
    f"executors={nb_executors};pages={N};liens={nb_liens};"
    f"prep_s={temps_preparation:.2f};iter_s={temps_iterations:.2f};"
    f"par_tour_s={temps_iterations / args.iterations:.2f};"
    f"somme={derniere_somme:.12f}"
)

# Nettoyage
rangs.unpersist(blocking=True)
liens_prepares.unpersist(blocking=True)
pages_degres.unpersist(blocking=True)

spark.stop()
