"""Classements finaux : top 20 PR, top 20 PPR (Nantes), top 20 PPR/PR.

Lit les Parquets de rangs ecrits par pagerank_wikipedia.py (--output) et
le Parquet des titres produit par prepare_graphe.py.

Exemple :
  spark-submit --master "$SPARK_MASTER" src/analyser_resultats.py \
      --pr "$RESULTATS/pr_2018" --ppr "$RESULTATS/ppr_nantes_2018" \
      --titres "$PARQUET_COMPLET/titres" \
      --sortie-md resultats/classements_2018.md
"""

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

parser = argparse.ArgumentParser()

parser.add_argument("--pr", required=True, help="Parquet des rangs PR")
parser.add_argument("--ppr", required=True, help="Parquet des rangs PPR")
parser.add_argument("--titres", required=True, help="Parquet des titres")
parser.add_argument("--top", type=int, default=20)
parser.add_argument(
    "--seuil",
    type=float,
    default=None,
    help="seuil absolu sur le PPR pour le ratio (defaut : facteur / N)"
)
parser.add_argument(
    "--facteur",
    type=float,
    default=1.0,
    help="seuil = facteur / N si --seuil n'est pas donne"
)
parser.add_argument(
    "--sortie-md",
    default=None,
    help="fichier Markdown local (tableaux prets pour le README)"
)

args = parser.parse_args()

spark = (
    SparkSession.builder
    .appName("Analyse PR / PPR")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# ==========================================
# 1. CHARGER ET JOINDRE
# ==========================================

pr = spark.read.parquet(args.pr).selectExpr("page", "rang as pr")
ppr = spark.read.parquet(args.ppr).selectExpr("page", "rang as ppr")
titres = spark.read.parquet(args.titres)

classement = pr.join(ppr, on="page", how="inner").cache()

N = classement.count()

print("Nombre de pages (PR inter PPR) :", N)
print("Somme PR  :", classement.agg(F.sum("pr")).first()[0])
print("Somme PPR :", classement.agg(F.sum("ppr")).first()[0])

# ==========================================
# 2. SEUIL POUR LE RAPPORT PPR / PR
# ==========================================
# Un PPR inferieur a 1/N est inferieur a ce qu'aurait une page au hasard
# sous teleportation uniforme : le ratio PPR/PR y est domine par le bruit
# de la queue de la distribution (PPR ~ 0 / PR ~ 0).

seuil = args.seuil if args.seuil is not None else args.facteur / N

print(f"\nSeuil PPR retenu : {seuil:.3e} (1/N = {1.0 / N:.3e})")

print("\n=== ETUDE DU SEUIL ===")
print("facteur (x 1/N) | seuil        | pages conservees")

lignes_seuils = []

for facteur in [0.0, 0.1, 1.0, 10.0, 100.0, 1000.0]:
    s = facteur / N
    nb = classement.filter(F.col("ppr") > s if facteur == 0.0
                           else F.col("ppr") >= s).count()
    lignes_seuils.append((facteur, s, nb))
    print(f"{facteur:>15g} | {s:.3e} | {nb}")

# ==========================================
# 3. CLASSEMENTS
# ==========================================

def avec_titres(df):
    """Joint les titres sur les quelques lignes du classement."""
    return (
        df.join(titres, on="page", how="left")
        .select("page", "titre", "pr", "ppr", "ratio")
    )

base = classement.withColumn(
    "ratio",
    F.when(F.col("pr") > 0, F.col("ppr") / F.col("pr"))
)

top_pr = avec_titres(
    base.orderBy(F.desc("pr"), F.asc("page")).limit(args.top)
).orderBy(F.desc("pr"), F.asc("page"))

top_ppr = avec_titres(
    base.orderBy(F.desc("ppr"), F.asc("page")).limit(args.top)
).orderBy(F.desc("ppr"), F.asc("page"))

top_ratio = avec_titres(
    base
    .filter((F.col("ppr") >= seuil) & (F.col("pr") > 0))
    .orderBy(F.desc("ratio"), F.asc("page"))
    .limit(args.top)
).orderBy(F.desc("ratio"), F.asc("page"))

resultats = [
    ("Top PageRank classique", top_pr.collect()),
    ("Top PPR depuis Nantes", top_ppr.collect()),
    (f"Top PPR/PR (PPR >= {seuil:.3e})", top_ratio.collect()),
]

# ==========================================
# 4. AFFICHAGE ET EXPORT MARKDOWN
# ==========================================

def tableau_md(lignes):
    sortie = [
        "| # | Page | ID | PR | PPR | PPR/PR |",
        "|--:|---|--:|--:|--:|--:|",
    ]
    for k, r in enumerate(lignes, start=1):
        titre = (r["titre"] or "?").replace("|", "\\|")
        ratio = f"{r['ratio']:.3g}" if r["ratio"] is not None else "-"
        sortie.append(
            f"| {k} | {titre} | {r['page']} "
            f"| {r['pr']:.3e} | {r['ppr']:.3e} | {ratio} |"
        )
    return "\n".join(sortie)

md = [f"Pages : {N} ; seuil PPR/PR : {seuil:.3e}\n"]

md.append("### Etude du seuil\n")
md.append("| facteur (x 1/N) | seuil | pages conservees |")
md.append("|--:|--:|--:|")
for facteur, s, nb in lignes_seuils:
    md.append(f"| {facteur:g} | {s:.3e} | {nb} |")
md.append("")

for nom, lignes in resultats:
    md.append(f"### {nom}\n")
    md.append(tableau_md(lignes))
    md.append("")

texte = "\n".join(md)

print("\n" + texte)

if args.sortie_md:
    with open(args.sortie_md, "w", encoding="utf-8") as f:
        f.write(texte + "\n")
    print(f"\nTableaux ecrits dans {args.sortie_md}")

spark.stop()
