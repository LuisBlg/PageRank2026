#!/usr/bin/env bash
# Reproduit la methode d'echantillonnage de liens utilisee pour le prototype.
# Attention : l'archive source fait environ 2,4 Go compressee et le traitement
# peut consommer beaucoup d'espace disque. A executer sur machine adaptee.
set -euo pipefail

SOURCE="data/wiki/enwiki.wikilink_graph.2018-03-01.csv.gz"
SORTIE="data/wiki/10pct"

if [[ ! -f "$SOURCE" ]]; then
  echo "Fichier manquant : $SOURCE" >&2
  echo "Telecharger la version 2018-03-01 depuis Zenodo (voir README)." >&2
  exit 1
fi
mkdir -p "$SORTIE"
if compgen -G "$SORTIE/part_*.tsv" > /dev/null; then
  echo "Des morceaux existent deja dans $SORTIE. Pas d'ecrasement automatique." >&2
  exit 1
fi

# Une ligne = un lien. Echantillon aleatoire de lignes, PAS 10 % des pages.
# Sorties de 500 000 lignes pour permettre a Spark de lire en parallele.
gzip -dc "$SOURCE" \
  | awk 'BEGIN {FS="\t"; srand(42)}
         NR==1 && $1=="page_id_from" {next}
         rand() < 0.10 {print}' \
  | split -l 500000 -d -a 4 --additional-suffix=.tsv - "$SORTIE/part_"

echo "Echantillon cree dans $SORTIE"
