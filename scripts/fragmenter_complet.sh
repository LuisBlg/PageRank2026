#!/usr/bin/env bash
# Decoupe le graphe COMPLET (tous les liens, sans en-tete) en fragments TSV
# de 500 000 lignes, pour que Spark puisse les lire en parallele
# (un .gz n'est pas decoupable : un seul coeur le lirait).
# Ne pas utiliser creer_echantillon_10pct.sh pour le graphe complet.
set -euo pipefail

SOURCE="${1:-data/wiki/enwiki.wikilink_graph.2018-03-01.csv.gz}"
SORTIE="${2:-data/wiki/complet_tsv}"

if [[ ! -f "$SOURCE" ]]; then
  echo "Fichier manquant : $SOURCE" >&2
  exit 1
fi
mkdir -p "$SORTIE"
if compgen -G "$SORTIE/part_*.tsv" > /dev/null; then
  echo "Des morceaux existent deja dans $SORTIE. Pas d'ecrasement automatique." >&2
  exit 1
fi

gzip -dc "$SOURCE" \
  | tail -n +2 \
  | split -l 500000 -d -a 5 --additional-suffix=.tsv - "$SORTIE/part_"

echo "Fragments crees dans $SORTIE : $(ls "$SORTIE" | wc -l) fichiers"
echo "Verification : lignes totales = $(cat "$SORTIE"/part_*.tsv | wc -l)"
