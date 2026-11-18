# PageRank et PageRank personnalisé sur Wikipédia (2026–2027)

**Projet universitaire — Large Scale Data Management — Pascal Molli**  
**État au 18 novembre 2026 : prototype fonctionnel sur petit graphe ; passage à l'échelle et rendu final à terminer.**

Ce dépôt contient une implémentation manuelle de **PageRank (PR)** et de **PageRank personnalisé (PPR) depuis la page Nantes** à l'aide des **DataFrames PySpark**. L'objectif final est d'appliquer les deux calculs au graphe des liens de Wikipédia en anglais (instantané du **1er mars 2018**), puis de comparer les résultats et les performances de Spark sur **2, 4 et 6 nœuds**.

> **Attention** — La version optimisée a réussi les 20 itérations sur un extrait de **20 000 liens**. Sur l'échantillon de **16 344 757 liens**, le chargement et la préparation ont abouti, mais la première itération n'a pas été terminée sur la machine locale. **Ne pas présenter le traitement du grand graphe comme validé.** Voir [la passation](docs/PASSATION.md).

## Objectif mathématique

Pour chaque page `p`, et pour chacune des **20 itérations** :

```text
r_nouveau(p) = (1 - d) * v(p)
             + d * ( somme_{u -> p} r(u) / deg(u) + v(p) * D )

d = 0,85
D = somme des rangs des pages sans lien sortant
```

- **PR classique** : `v(p) = 1 / N` pour toutes les pages (ensemble des sources **et** des destinations).
- **PPR Nantes** : `v(67453) = 1` et `v(p) = 0` pour les autres pages.
- Initialisation : `r = v`. À chaque itération, la somme des rangs doit rester proche de `1`.
- L'implémentation ne fait appel ni aux **RDD dans le code applicatif** ni à **GraphFrames**.

## Ce qui fonctionne

| Fonctionnalité | État |
|---|---|
| PR / PPR sur un graphe de 6 pages, contrôle avec NetworkX | ✅ Testés |
| PR et PPR optimisés, **20 itérations** sur **20 000 liens** | ✅ Testés |
| Masses de pages sans sortie, téléportation, contrôle `sum(rangs)` | ✅ Testés |
| `repartition(source)`, caches et `localCheckpoint` | ✅ Plans inspectés sur 20 000 liens |
| Une agrégation commune des contributions et des pages sans sortie via la clé fictive `-1` | ✅ Testée sur 20 000 liens |
| Échantillon Wikipédia (10 % des **liens**) converti en Parquet | ✅ Préparé |
| Lecture/préparation de l'échantillon de 16,3 M de liens dans le programme commun | ✅ Réalisées (62,96 s lors d'un essai local) |
| Première itération sur 16,3 M de liens | ❌ Inachevée (ordinateur local instable) |
| Calcul complet du graphe Wikipédia | ⏳ À faire |
| Classements finaux, ratio PPR/PR, titre des pages, benchmarks 2/4/6 nœuds | ⏳ À faire |

**Important :** « un seul shuffle par itération » a été observé dans le **plan d'agrégation** sur les petits tests. Le nombre total de shuffles exécutés sur un cluster (y compris jobs annexes/checkpoints) doit encore être vérifié dans **Spark UI**. Les plans ont été examinés avec AQE et broadcast désactivés.

## Organisation

```text
.
├── src/
│   ├── pagerank_wikipedia.py        # Programme commun PR/PPR (non validé à grande échelle)
│   ├── prepare_graphe.py            # TSV découpé -> Parquet (liens, pages, degrés)
│   └── verifier_wikipedia10.py      # Schémas et contrôle de Nantes
├── exemples/
│   ├── pagerank.py                  # Graphe jouet de 6 pages, PR
│   ├── ppr.py                       # Graphe jouet de 6 pages, PPR
│   └── compare_rangs.py             # Ratio PPR/PR sur le graphe jouet uniquement
├── experiences/
│   ├── test_partitionnement.py      # Plans de jointure et partitionnement
│   ├── test_iterations.py           # PR sur 20 000 liens (ancienne méthode)
│   ├── test_ppr_iterations.py       # PPR sur 20 000 liens (ancienne méthode)
│   ├── test_pr_shuffle.py           # PR avec agrégation commune, 20 000 liens
│   ├── test_ppr_shuffle.py          # PPR avec agrégation commune, 20 000 liens
│   └── lire_wikipedia.py            # Vérification du TSV découpé
├── tests/
│   └── test_networkx.py             # Comparaison de référence (script autonome)
├── scripts/
│   └── creer_echantillon_10pct.sh   # Echantillonnage de lignes et découpage TSV
├── docs/
│   ├── RESULTATS.md                 # Chiffres et validations réellement obtenus
│   └── PASSATION.md                 # Guide pour poursuivre le projet
├── requirements.txt
└── .gitignore
```

Le dossier `data/`, l'environnement `.venv/` et les sorties `resultats/` sont volontairement **exclus du dépôt Git**. Les preuves chiffrées sont recopiées dans [`docs/RESULTATS.md`](docs/RESULTATS.md). Les données ne sont **pas** fournies dans ce dépôt.

## Installation

Prérequis testés en local : **Linux/Ubuntu**, **Python 3.13**, **Java 21**, PySpark et NetworkX. Le fichier `requirements.txt` reprend les versions de l'environnement local : `pyspark==4.3.0`, `networkx==3.7`.

Depuis la racine du dépôt :

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

Vérification sans calcul coûteux :

```bash
python src/pagerank_wikipedia.py --help
```

Les commandes des scripts doivent être lancées **depuis la racine du dépôt**, car les chemins d'entrée sont relatifs.

## Données Wikipédia

Source : [WikiLinkGraphs sur Zenodo](https://zenodo.org/records/2539424), fichier **`enwiki.wikilink_graph.2018-03-01.csv.gz`** (~2,4 Go compressés). Les données décrivent les liens entre articles de Wikipédia en anglais à la date du 1er mars 2018.

1. Télécharger le fichier `.csv.gz` et le placer sous `data/wiki/`.
2. Créer les fragments TSV :

   ```bash
   bash scripts/creer_echantillon_10pct.sh
   ```

3. Transformer les fragments en Parquet (opération potentiellement volumineuse) :

   ```bash
   python src/prepare_graphe.py
   ```

4. Contrôler les fichiers produits :

   ```bash
   python src/verifier_wikipedia10.py
   ```

Les chemins générés sont :

```text
data/wiki/parquet10/liens/    # source, destination
data/wiki/parquet10/pages/    # page
data/wiki/parquet10/degres/   # source, degre
data/wiki/10pct/part_*.tsv   # fichiers TSV de l'échantillon
```

**Attention** : l'échantillonnage est fait sur les **lignes/liens**, et non sur les sommets ; il modifie les degrés sortants et la structure du graphe. Les classements sur ce sous-graphe ne peuvent pas être présentés comme les classements officiels du Wikipédia complet. Il est créé avec `awk rand()` (initialisé avec `srand(42)`) : ses résultats peuvent dépendre de l'implémentation d'`awk`.

## Exécutions de référence (petite échelle)

Ces scripts sont exécutables sur le graphe jouet ou sur un extrait de 20 000 liens, sous réserve que le Parquet de l'échantillon soit présent :

```bash
python exemples/pagerank.py
python exemples/ppr.py
python tests/test_networkx.py

python experiences/test_pr_shuffle.py
python experiences/test_ppr_shuffle.py
```

Les scripts `test_*_shuffle.py` réalisent **20 itérations sur 20 000 liens**, incluent les plans Spark et vérifient la somme des rangs. `tests/test_networkx.py` compare les classements de référence à convergence : ce n'est **pas** un test automatisé comparant numériquement le même nombre d'itérations.

## Programme commun pour Wikipédia (à reprendre sur cluster)

`src/pagerank_wikipedia.py` contient les deux modes :

```bash
# Commande d'exemple uniquement : consommatrice de RAM et de disque.
spark-submit --master 'local[2]' --driver-memory 4g   src/pagerank_wikipedia.py --mode ppr --iterations 1   --partitions 32 --show-plan

# PR classique : même code, autre vecteur v.
spark-submit --master 'local[2]' --driver-memory 4g   src/pagerank_wikipedia.py --mode pr --iterations 1   --partitions 32 --show-plan
```

⚠️ **Ces commandes ont provoqué une instabilité de la machine locale lors du PPR de grande taille. Ne pas les relancer sans ressources adéquates.** Sur un cluster, adapter `spark-submit`, les ressources et les chemins des données, puis valider progressivement.

Paramètres du programme : `--mode {pr,ppr}`, `--iterations`, `--partitions`, `--show-plan`. Le dossier d'entrée `data/wiki/parquet10` et l'identifiant Nantes `67453` sont encore codés en dur. Le programme **n'enregistre pas encore les rangs finaux** : il les affiche simplement avec `show(10)`.

## Optimisations expérimentées

- Partitionnement compatible des liens et rangs par `source`, afin de limiter les `Exchange` sur la jointure.
- Cache `MEMORY_AND_DISK` pour les liens/pages préparés ; `localCheckpoint(eager=True)` pour couper la lignée des itérations.
- Destination fictive `-1` pour collecter la masse des pages sans sortie dans **la même agrégation `groupBy`** que les contributions classiques.
- Plans `explain()` observés : `SortMergeJoin` sans `Exchange` actif supplémentaire au niveau de la jointure, puis `Exchange hashpartitioning(...)` sur l'agrégation.

La preuve du **nombre de shuffles réellement exécutés à chaque itération** et l'analyse des effets d'AQE restent à compléter sur Spark UI. Attention : `localCheckpoint` repose sur un stockage local et n'offre pas une reprise fiable après la perte d'un exécuteur.

## Travail restant

La liste priorisée, les limitations identifiées et les étapes à effectuer sur le cluster figurent dans **[docs/PASSATION.md](docs/PASSATION.md)**. Il reste notamment : valider le calcul sur le grand graphe, enregistrer les deux scores Parquet, obtenir les top 20 et le ratio PPR/PR avec un seuil justifié, vérifier les shuffles, comparer 2/4/6 nœuds à ressources contrôlées, puis rédiger l'analyse et le README final.

---

**État du dépôt :** code d'implémentation et preuves de tests locaux, **pas encore un rendu de benchmark complet**.
