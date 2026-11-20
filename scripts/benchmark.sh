#!/usr/bin/env bash
# Lance PR puis PPR (20 iterations) sur un cluster Spark Standalone et
# range les logs + une ligne CSV par essai dans resultats/benchmark/.
#
# Usage : NB_NOEUDS=2 bash scripts/benchmark.sh
#
# Variables a definir AVANT :
#   SPARK_MASTER   spark://ADRESSE:7077
#   DATASET        dossier Parquet d'entree (liens, pages, degres)
#   RESULTATS      dossier de sortie des rangs (visible par tous les workers)
# Variables optionnelles :
#   NB_NOEUDS (2)  CORES_PAR_NOEUD (4)  MEM_EXECUTOR (6g)  MEM_DRIVER (8g)
#   PARTITIONS (32)  ITERATIONS (20)  ESSAI (1)  EXTRA_ARGS (ex: --aqe)
#
# Un executeur par noeud : --executor-cores = coeurs du noeud et
# --total-executor-cores = NB_NOEUDS * CORES_PAR_NOEUD. Verifier dans la
# Spark UI (onglet Executors) que le nombre d'executeurs est bien NB_NOEUDS.
# Contrainte du sujet : NB_NOEUDS * CORES_PAR_NOEUD <= 32 (6 noeuds => 5 max).
set -euo pipefail

: "${SPARK_MASTER:?definir SPARK_MASTER}"
: "${DATASET:?definir DATASET}"
: "${RESULTATS:?definir RESULTATS}"

NB_NOEUDS="${NB_NOEUDS:-2}"
CORES_PAR_NOEUD="${CORES_PAR_NOEUD:-4}"
MEM_EXECUTOR="${MEM_EXECUTOR:-6g}"
MEM_DRIVER="${MEM_DRIVER:-8g}"
PARTITIONS="${PARTITIONS:-32}"
ITERATIONS="${ITERATIONS:-20}"
ESSAI="${ESSAI:-1}"
EXTRA_ARGS="${EXTRA_ARGS:-}"

TOTAL=$((NB_NOEUDS * CORES_PAR_NOEUD))
if (( TOTAL > 32 )); then
  echo "Total $TOTAL vCPU > 32 : interdit par le sujet." >&2
  exit 1
fi

LOGS="resultats/benchmark"
mkdir -p "$LOGS"
CSV="$LOGS/benchmark.csv"
[[ -f "$CSV" ]] || echo "noeuds;cores_par_noeud;essai;ligne_resultat" > "$CSV"

for MODE in pr ppr; do
  LOG="$LOGS/${MODE}_${NB_NOEUDS}noeuds_essai${ESSAI}.log"
  echo ">>> $MODE sur $NB_NOEUDS noeuds ($TOTAL vCPU), log : $LOG"

  spark-submit --master "$SPARK_MASTER" --deploy-mode client \
    --driver-memory "$MEM_DRIVER" --executor-memory "$MEM_EXECUTOR" \
    --executor-cores "$CORES_PAR_NOEUD" --total-executor-cores "$TOTAL" \
    src/pagerank_wikipedia.py \
    --mode "$MODE" --iterations "$ITERATIONS" --partitions "$PARTITIONS" \
    --show-plan --input "$DATASET" \
    --output "$RESULTATS/${MODE}_${NB_NOEUDS}noeuds_essai${ESSAI}" \
    $EXTRA_ARGS 2>&1 | tee "$LOG"

  LIGNE=$(grep '^RESULTAT;' "$LOG" | tail -n 1 || true)
  echo "${NB_NOEUDS};${CORES_PAR_NOEUD};${ESSAI};${LIGNE}" >> "$CSV"
done

echo "Termine. Resume dans $CSV"
