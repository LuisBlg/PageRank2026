"""Diagnostic du classement PPR/PR.

Objectif : verifier pourquoi le haut du classement PPR/PR est occupe par des
pages a PR minimal (une seule page source, Nantes), puis proposer un
classement avec un plancher sur le PR.

Sortie : tableaux markdown a coller dans le README.

Usage (Dataproc) :
  gcloud dataproc jobs submit pyspark src/diagnostic_ratio.py \
    --cluster=pr-analyse --region=$REGION -- \
    --pr $BUCKET/out/pr_6n --ppr $BUCKET/out/ppr_6n \
    --titres $BUCKET/parquet_full/titres --liens $BUCKET/parquet_full/liens \
    2>&1 | tee resultats/diagnostic_ratio.log
"""

import argparse

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

parser = argparse.ArgumentParser()
parser.add_argument("--pr", required=True, help="rangs PR (Parquet)")
parser.add_argument("--ppr", required=True, help="rangs PPR (Parquet)")
parser.add_argument("--titres", required=True, help="titres (Parquet)")
parser.add_argument("--liens", required=True, help="liens (source, destination)")
parser.add_argument("--n-top", type=int, default=20)
args = parser.parse_args()

NANTES = 67453
TOP = args.n_top

spark = SparkSession.builder.appName("Diagnostic PPR/PR").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")


# ==========================================
# 1. CHARGEMENT
# ==========================================

pr = spark.read.parquet(args.pr).select(F.col("page").alias("source"), F.col("rang").alias("pr"))
ppr = spark.read.parquet(args.ppr).select(F.col("page").alias("source"), F.col("rang").alias("ppr"))
liens = spark.read.parquet(args.liens).select("source", "destination")

# Le schema des titres n'est pas suppose : premiere colonne entiere = id,
# premiere colonne texte = titre.
titres_brut = spark.read.parquet(args.titres)
col_id = next(
    f.name for f in titres_brut.schema.fields
    if f.dataType.typeName() in ("long", "integer")
)
col_titre = next(
    f.name for f in titres_brut.schema.fields
    if f.dataType.typeName() == "string"
)
titres = (
    titres_brut
    .select(
        F.col(col_id).cast("long").alias("source"),
        F.col(col_titre).alias("titre"),
    )
    .dropDuplicates(["source"])
)

deg_entrant = (
    liens.groupBy("destination")
    .agg(F.count("*").alias("deg_entrant"))
    .withColumnRenamed("destination", "source")
)

tout = (
    pr.join(ppr, "source")
    .join(titres, "source", "left")
    .join(deg_entrant, "source", "left")
    .fillna({"deg_entrant": 0})
    .withColumn("ratio", F.col("ppr") / F.col("pr"))
    .persist(StorageLevel.MEMORY_AND_DISK)
)

N = tout.count()
SEUIL = 1.0 / N
print(f"Pages : {N}  |  1/N = {SEUIL:.3e}")


def fmt(x):
    return f"{x:.3e}"


def tableau(df, titre_section):
    """Affiche les `TOP` premieres lignes (deja triees) en markdown."""
    print(f"\n### {titre_section}\n")
    print("| # | Page | ID | PR | PPR | PPR/PR | deg. entrant |")
    print("|--:|---|--:|--:|--:|--:|--:|")
    for i, r in enumerate(df.limit(TOP).collect(), start=1):
        print(
            f"| {i} | {r['titre']} | {r['source']} | {fmt(r['pr'])} | "
            f"{fmt(r['ppr'])} | {r['ratio']:.3g} | {r['deg_entrant']} |"
        )


def classement(df):
    return df.orderBy(F.desc("ratio"), F.asc("source"))


# ==========================================
# 2. CLASSEMENT ACTUEL + DEGRE ENTRANT
# ==========================================

actuel = tout.filter(F.col("ppr") >= SEUIL)
n_actuel = actuel.count()
tableau(classement(actuel), f"A. Classement actuel (PPR >= 1/N), {n_actuel} pages")

print("\n### Degre entrant des pages conservees par le seuil PPR >= 1/N\n")
print("| degre entrant | pages | part |")
print("|---|--:|--:|")
for borne in (1, 2, 5, 10):
    n_b = actuel.filter(F.col("deg_entrant") <= borne).count()
    print(f"| <= {borne} | {n_b} | {100.0 * n_b / n_actuel:.1f} % |")

# ==========================================
# 3. QUI POINTE VERS LES PAGES A DEGRE ENTRANT 1 ?
# ==========================================

haut = classement(actuel).limit(TOP).collect()
ids_deg1 = [r["source"] for r in haut if r["deg_entrant"] == 1]
print(
    f"\nPages du top {TOP} avec un seul lien entrant : "
    f"{len(ids_deg1)} / {len(haut)}"
)

if ids_deg1:
    uniques = (
        liens.filter(F.col("destination").isin(ids_deg1))
        .join(titres.withColumnRenamed("titre", "titre_source"), "source", "left")
        .join(
            titres.withColumnRenamed("source", "destination")
            .withColumnRenamed("titre", "titre_dest"),
            "destination",
            "left",
        )
        .select("destination", "titre_dest", "source", "titre_source")
        .collect()
    )
    print("\n### Source unique de chaque page a degre entrant 1\n")
    print("| Page | ID | Seule page qui y renvoie |")
    print("|---|--:|---|")
    for r in uniques:
        marque = "  <- Nantes" if r["source"] == NANTES else ""
        print(
            f"| {r['titre_dest']} | {r['destination']} | "
            f"{r['titre_source']} ({r['source']}){marque} |"
        )

# ==========================================
# 4. JUMEAUX DE TITRE (redirections non resolues ?)
# ==========================================


def normaliser(c):
    return F.lower(
        F.translate(
            c,
            "àâäéèêëîïôöùûüçÀÂÄÉÈÊËÎÏÔÖÙÛÜÇ",
            "aaaeeeeiioouuucAAAEEEEIIOOUUUC",
        )
    )


candidats = [r for r in haut if r["titre"] is not None]
noms_norm = [
    r[0]
    for r in spark.createDataFrame(
        [(r["titre"],) for r in candidats], ["t"]
    ).select(normaliser(F.col("t"))).distinct().collect()
]

jumeaux = (
    titres.withColumn("titre_norm", normaliser(F.col("titre")))
    .filter(F.col("titre_norm").isin(noms_norm))
    .join(tout.select("source", "pr", "deg_entrant"), "source", "left")
)

paires = []
tous = jumeaux.collect()
par_nom = {}
for r in tous:
    par_nom.setdefault(r["titre_norm"], []).append(r)
for nom, lignes in par_nom.items():
    if len(lignes) > 1:
        paires.append(lignes)

print("\n### Titres identiques a la casse et aux accents pres\n")
if paires:
    print("| Titre | ID | PR | deg. entrant |")
    print("|---|--:|--:|--:|")
    for lignes in paires:
        for r in sorted(lignes, key=lambda x: x["source"]):
            print(
                f"| {r['titre']} | {r['source']} | {fmt(r['pr'])} | "
                f"{r['deg_entrant']} |"
            )
        print("| | | | |")
else:
    print("Aucun jumeau trouve parmi les pages du haut du classement.")

# ==========================================
# 5. PLANCHER SUR LE PR
# ==========================================
# Un PR proche du plancher de teleportation (0,15/N + part des puits)
# correspond a une page quasiment sans lien entrant : le rapport PPR/PR
# y est numeriquement instable.

print("\n### Etude du plancher de PR (avec PPR >= 1/N)\n")
print("| plancher PR (x 1/N) | plancher | pages conservees | part |")
print("|--:|--:|--:|--:|")
for f in (0, 0.5, 1, 2, 5, 10):
    n_f = actuel.filter(F.col("pr") >= f * SEUIL).count()
    print(f"| {f} | {fmt(f * SEUIL)} | {n_f} | {100.0 * n_f / N:.2f} % |")

b = tout.filter((F.col("ppr") >= SEUIL) & (F.col("pr") >= SEUIL))
tableau(
    classement(b),
    f"B. PPR >= 1/N et PR >= 1/N, {b.count()} pages",
)

c = tout.filter((F.col("ppr") >= 10 * SEUIL) & (F.col("pr") >= SEUIL))
tableau(
    classement(c),
    f"C. PPR >= 10/N et PR >= 1/N, {c.count()} pages",
)

tout.unpersist()
spark.stop()
