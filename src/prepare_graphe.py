"""Preparation du graphe Wikipedia : TSV decoupes -> Parquet.

Produit, dans le dossier de sortie :
  liens/   (source, destination)
  pages/   (page)             toutes les pages, sources ET destinations
  degres/  (source, degre)    pages ayant au moins un lien sortant
  titres/  (page, titre)      pour afficher les classements

Exemples :
  # echantillon 10 % (comportement historique, valeurs par defaut)
  python src/prepare_graphe.py

  # graphe complet sur le cluster
  spark-submit --master "$SPARK_MASTER" src/prepare_graphe.py \
      --input-glob "$TSV_COMPLET" --output "$PARQUET_COMPLET"
"""

import argparse
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, LongType, StringType
)

# ==========================================
# 0. PARAMETRES
# ==========================================

parser = argparse.ArgumentParser()

parser.add_argument(
    "--input-glob",
    default="data/wiki/10pct/part_*.tsv",
    help="fragments TSV a lire (sans en-tete)"
)

parser.add_argument(
    "--output",
    default="data/wiki/parquet10",
    help="dossier de sortie (liens, pages, degres, titres)"
)

parser.add_argument(
    "--master",
    default=None,
    help="optionnel ; laisser vide avec spark-submit"
)

parser.add_argument(
    "--partitions",
    type=int,
    default=16,
    help="valeur de spark.sql.shuffle.partitions"
)

args = parser.parse_args()

NANTES = 67453

# ==========================================
# 1. DEMARRER SPARK
# ==========================================

builder = (
    SparkSession.builder
    .appName("Preparation graphe Wikipedia")
    .config("spark.sql.shuffle.partitions", str(args.partitions))
)

if args.master:
    builder = builder.master(args.master)

spark = builder.getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

debut = time.perf_counter()

# ==========================================
# 2. CHARGER LES DONNEES
# ==========================================

schema = StructType([
    StructField("page_id_from", LongType()),
    StructField("page_title_from", StringType()),
    StructField("page_id_to", LongType()),
    StructField("page_title_to", StringType())
])

# quote="" : des titres Wikipedia contiennent des guillemets ("), qui
# casseraient le decoupage des lignes avec le caractere de citation
# par defaut de Spark.
donnees = (
    spark.read
    .option("sep", "\t")
    .option("quote", "")
    .schema(schema)
    .csv(args.input_glob)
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

liens.repartition(args.partitions).write.mode("overwrite").parquet(f"{args.output}/liens")

print("Liens sauvegardes !")

# Relire la version Parquet
liens = spark.read.parquet(f"{args.output}/liens")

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

pages.write.mode("overwrite").parquet(f"{args.output}/pages")

print("Pages sauvegardees !")

# ==========================================
# 5. PREPARER LES DEGRES SORTANTS
# ==========================================

degres = (
    liens.groupBy("source")
    .agg(F.count("*").alias("degre"))
)

degres.write.mode("overwrite").parquet(f"{args.output}/degres")

print("Degres sauvegardes !")

# ==========================================
# 6. PREPARER LES TITRES (ID -> titre)
# ==========================================

titres_from = (
    donnees
    .select(
        F.col("page_id_from").alias("page"),
        F.col("page_title_from").alias("titre")
    )
    .distinct()
)

titres_to = (
    donnees
    .select(
        F.col("page_id_to").alias("page"),
        F.col("page_title_to").alias("titre")
    )
    .distinct()
)

titres = (
    titres_from
    .unionByName(titres_to)
    .filter(F.col("page").isNotNull())
    .dropDuplicates(["page"])
)

titres.write.mode("overwrite").parquet(f"{args.output}/titres")

print("Titres sauvegardes !")

# ==========================================
# 7. VERIFIER LES RESULTATS
# ==========================================

liens = spark.read.parquet(f"{args.output}/liens")
pages = spark.read.parquet(f"{args.output}/pages")
degres = spark.read.parquet(f"{args.output}/degres")
titres = spark.read.parquet(f"{args.output}/titres")

print("\n=== VERIFICATIONS ===")

nb_pages = pages.count()

print("Nombre de liens :", liens.count())
print("Nombre de pages :", nb_pages)
print("Pages avec liens sortants :", degres.count())
print("Pages avec un titre :", titres.count())

# Nantes doit exister dans notre graphe
nantes = pages.filter(F.col("page") == NANTES).count()

print("Nantes presente :", nantes == 1)

assert nantes == 1, "Nantes absente du graphe !"

print("Titre de Nantes :")
titres.filter(F.col("page") == NANTES).show(truncate=False)

print(f"Temps total de preparation : {time.perf_counter() - debut:.2f} s")

spark.stop()
