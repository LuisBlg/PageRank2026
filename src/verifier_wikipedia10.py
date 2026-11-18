
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

NANTES = 67453

spark = (
    SparkSession.builder
    .appName("Verification Wikipedia 10 pourcent")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "16")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

DOSSIER = "data/wiki/parquet10"

# Charger les fichiers deja prepares
liens = spark.read.parquet(f"{DOSSIER}/liens")
pages = spark.read.parquet(f"{DOSSIER}/pages")
degres = spark.read.parquet(f"{DOSSIER}/degres")

print("\n=== STRUCTURE DES DONNEES ===")
liens.printSchema()
pages.printSchema()
degres.printSchema()

# Nantes est-elle dans le graphe ?
nantes_presente = (
    pages
    .filter(F.col("page") == NANTES)
    .limit(1)
    .count() > 0
)

print("\nNantes presente :", nantes_presente)

# Nombre de liens sortants de Nantes
ligne_degre = (
    degres
    .filter(F.col("source") == NANTES)
    .first()
)

degre_nantes = (
    ligne_degre["degre"]
    if ligne_degre is not None
    else 0
)

print("Liens sortants de Nantes :", degre_nantes)

# Nombre de liens entrants vers Nantes
liens_entrants = (
    liens
    .filter(F.col("destination") == NANTES)
    .count()
)

print("Liens entrants vers Nantes :", liens_entrants)

# Quelques liens qui partent de Nantes
print("\n=== EXEMPLES DE LIENS DE NANTES ===")

liens.filter(
    F.col("source") == NANTES
).show(10, truncate=False)

if not nantes_presente:
    print("ATTENTION : Nantes est absente du graphe.")
elif degre_nantes == 0:
    print("ATTENTION : Nantes n'a aucun lien sortant.")
else:
    print("OK : Nantes peut servir de depart au PPR.")

spark.stop()
