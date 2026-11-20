# PageRank et PageRank personnalisé sur Wikipédia (2026–2027)

**Projet — Large Scale Data Management (Pascal Molli)**
**Groupe : [Prénom NOM], [Prénom NOM], [Prénom NOM]** — Dépôt : [URL du dépôt]

Ce dépôt implémente à la main, avec les **DataFrames PySpark** (ni RDD dans le code applicatif, ni GraphFrames), le **PageRank (PR)** et le **PageRank personnalisé (PPR) depuis la page Nantes** sur le graphe des liens de Wikipédia en anglais (WikiLinkGraphs, instantané du 1er mars 2018).

> **Périmètre réel des résultats — à lire avant tout.**
> Les résultats ci-dessous portent sur un **échantillon aléatoire de 10 % des liens** (16 344 757 liens, 6 174 257 pages), **pas sur le graphe complet**. Ils ont été obtenus sur **une seule machine** (Spark en mode `local[2]`). Le benchmark **2 / 4 / 6 nœuds n'a pas pu être réalisé** (aucun cluster disponible) et le bonus 2008 n'a pas été fait. Voir [Limites](#limites).

## Algorithme

Pour chaque page `p` et chacune des **20 itérations** (départ `r = v`) :

```text
r_nouveau(p) = (1 - d) * v(p) + d * ( somme_{u -> p} r(u) / deg(u) + v(p) * D )
d = 0,85 ; D = somme des rangs des pages sans lien sortant
```

- **PR** : `v(p) = 1/N` pour toutes les pages (sources et destinations).
- **PPR Nantes** : `v(67453) = 1`, `v(p) = 0` sinon.
- La somme des rangs est vérifiée à chaque itération (assertion à 1e-7).

Validation de la formule : `tests/test_formule_python.py` réimplémente la formule en Python pur et la compare à `networkx.pagerank` (PR et PPR) ; l'écart maximal à convergence est de l'ordre de 1e-14 (à 20 itérations : ~3e-8 en PR, ~4e-7 en PPR, ce qui est attendu).

## Résultats sur l'échantillon à 10 % des liens

Contexte : l'échantillonnage porte sur les **liens**, pas sur les pages ; il réduit les degrés sortants (Nantes passe à 62 liens sortants et 273 entrants). Ces classements ne sont **pas** ceux du Wikipédia complet.

### Top 20 du PageRank — le centre de Wikipédia

| # | Page | PR |
|--:|---|--:|
| 1 | United States | 1.379e-03 |
| 2 | Animal | 5.708e-04 |
| 3 | Association football | 5.457e-04 |
| 4 | World War II | 5.374e-04 |
| 5 | United Kingdom | 5.136e-04 |
| 6 | Germany | 5.052e-04 |
| 7 | India | 4.921e-04 |
| 8 | Canada | 4.829e-04 |
| 9 | Arthropod | 4.313e-04 |
| 10 | Australia | 4.188e-04 |
| 11 | England | 4.122e-04 |
| 12 | Insect | 4.091e-04 |
| 13 | New York City | 4.006e-04 |
| 14 | Italy | 3.856e-04 |
| 15 | London | 3.803e-04 |
| 16 | List of sovereign states | 3.781e-04 |
| 17 | Japan | 3.673e-04 |
| 18 | Poland | 3.645e-04 |
| 19 | The New York Times | 3.636e-04 |
| 20 | Iran | 3.524e-04 |

**Commentaire.** L'entité au centre de cet échantillon est **United States**, avec un PR environ 2,4 fois supérieur à celui de la deuxième page (Animal). Le reste du top 20 est dominé par des pays et territoires (Royaume-Uni, Allemagne, Inde, Canada, Australie, Italie, Japon, Pologne, Iran), des villes mondiales (New York, Londres), la Seconde Guerre mondiale et le football. Trois pages de biologie (**Animal, Arthropod, Insect**) se glissent dans le haut du classement : hypothèse non vérifiée, elles sont probablement très liées parce que les nombreux articles d'espèces pointent vers elles. Comme seuls 10 % des liens sont conservés, les valeurs absolues et peut-être l'ordre exact de pages proches (rangs 6 à 20, aux PR très voisins) auraient pu changer sur le graphe complet.

### Top 20 du PPR depuis Nantes

| # | Page | PPR |
|--:|---|--:|
| 1 | Nantes | 2.532e-01 |
| 2 | Paris | 4.289e-03 |
| 3 | Loire-Atlantique | 4.108e-03 |
| 4 | Théâtre Graslin | 4.061e-03 |
| 5 | Prefectures in France | 4.001e-03 |
| 6 | HBC Nantes | 3.668e-03 |
| 7 | Roland | 3.589e-03 |
| 8 | Bouguenais | 3.572e-03 |
| 9 | Franks | 3.569e-03 |
| 10 | Tin | 3.541e-03 |
| 11 | Necropolis | 3.538e-03 |
| 12 | SNCF | 3.533e-03 |
| 13 | Jules Verne | 3.525e-03 |
| 14 | Turin | 3.523e-03 |
| 15 | Science fiction | 3.522e-03 |
| 16 | Stendhal | 3.518e-03 |
| 17 | Feudalism | 3.513e-03 |
| 18 | Warsaw | 3.513e-03 |
| 19 | Ancien Régime | 3.511e-03 |
| 20 | Nice | 3.507e-03 |

**Commentaire.** Nantes concentre **25,3 %** de la masse : le surfeur y revient à chaque téléportation (y compris la masse des pages sans lien sortant). Les pages suivantes forment un **palier** autour de 3,5e-3. Ce palier s'explique par la structure du graphe : une page qui n'est atteinte que par un lien depuis Nantes reçoit `0,85 × 0,2532 / 62 ≈ 3,47e-3` (62 = liens sortants de Nantes dans l'échantillon), valeur que l'on retrouve dans les tableaux. Les pages du palier sont donc très probablement des **voisins directs de Nantes** ; ce classement reflète surtout *quels* liens de Nantes ont été conservés par l'échantillonnage (d'où des pages inattendues comme Roland, Franks ou Tin), plutôt qu'une proximité thématique fine. On y trouve aussi des pages à fort PR global (Paris, Science fiction, Feudalism, Warsaw, Nice) : le PPR brut mélange le voisinage de Nantes et la centralité générale de Wikipédia, ce qui justifie le rapport PPR/PR.

### Top 20 du rapport PPR / PR

Seuil : PPR ≥ 1/N = **1,620e-07** (N = 6 174 257 pages).

| # | Page | PR | PPR | PPR/PR |
|--:|---|--:|--:|--:|
| 1 | Nantes | 9.339e-06 | 2.532e-01 | 2.71e+04 |
| 2 | A83 autoroute | 1.799e-07 | 3.471e-03 | 1.93e+04 |
| 3 | Le Lieu unique | 1.799e-07 | 3.471e-03 | 1.93e+04 |
| 4 | Black Venus (2010 film) | 1.799e-07 | 3.471e-03 | 1.93e+04 |
| 5 | Coupes de France | 1.799e-07 | 3.471e-03 | 1.93e+04 |
| 6 | Nantes-Atlantic National College of Veterinary Medicine, Food Science and Engineering | 1.799e-07 | 3.471e-03 | 1.93e+04 |
| 7 | European Green Capital Award | 1.829e-07 | 3.471e-03 | 1.90e+04 |
| 8 | Sainte-Luce-sur-Loire | 1.853e-07 | 3.471e-03 | 1.87e+04 |
| 9 | Timeline of Nantes | 1.874e-07 | 3.471e-03 | 1.85e+04 |
| 10 | Théâtre Graslin | 2.271e-07 | 4.061e-03 | 1.79e+04 |
| 11 | Aéroport du Grand Ouest | 2.011e-07 | 3.471e-03 | 1.73e+04 |
| 12 | War of the Breton Succession | 2.157e-07 | 3.471e-03 | 1.61e+04 |
| 13 | Bourgneuf-en-Retz | 2.240e-07 | 3.471e-03 | 1.55e+04 |
| 14 | Bouguenais | 2.332e-07 | 3.572e-03 | 1.53e+04 |
| 15 | Dukes of Brittany | 2.333e-07 | 3.472e-03 | 1.49e+04 |
| 16 | Rezé | 2.459e-07 | 3.471e-03 | 1.41e+04 |
| 17 | Mathurin Crucy | 2.450e-07 | 3.452e-03 | 1.41e+04 |
| 18 | André Pieyre de Mandiargues | 2.775e-07 | 3.471e-03 | 1.25e+04 |
| 19 | Fay-de-Bretagne | 2.372e-07 | 2.950e-03 | 1.24e+04 |
| 20 | Epitech | 2.796e-07 | 3.471e-03 | 1.24e+04 |

**Commentaire.** Le rapport fait apparaître ce qui est **propre à Nantes** : infrastructures et institutions locales (A83, Aéroport du Grand Ouest, Le Lieu unique, Théâtre Graslin, École vétérinaire Oniris, Epitech), communes de l'agglomération (Rezé, Bouguenais, Sainte-Luce-sur-Loire, Bourgneuf-en-Retz, Fay-de-Bretagne), histoire bretonne (Dukes of Brittany, War of the Breton Succession), personnalités locales (Mathurin Crucy, André Pieyre de Mandiargues) et le prix *European Green Capital*. Les pages générales dominantes en PR (United States, Germany…) en disparaissent.

**Comparaison des trois classements.**

- Le **PR** classe des pages de portée mondiale ; le **PPR brut** est dominé par Nantes puis par ses voisins directs, avec quelques pages centrales (Paris, Nice, Warsaw) ; le **rapport PPR/PR** isole presque exclusivement le voisinage local.
- Parmi les pages du top 20 PR, le PPR/PR varie de 0,013 (Insect) à 2,33 (England) : les pages de biologie (Animal 0,072 ; Arthropod 0,059 ; Insect 0,013) sont très peu visitées depuis Nantes, alors que England (2,33), The New York Times (1,66), Italy (1,29) et Japan (1,07) le sont plus qu'un surfeur uniforme ne le ferait ; Paris, absent du top 20 PR, atteint 19,3.
- Plusieurs pages du top PPR/PR ont **exactement le même PR (1,799e-07) et le même PPR (3,471e-03)** : leur unique lien entrant est celui de Nantes. Vérification par le calcul : `0,85 × 9,339e-6 / 62 + 0,15/N + 0,85 × 0,2004/N ≈ 1,799e-07` (PR) et `0,85 × 0,2532 / 62 ≈ 3,471e-03` (PPR), ce qui confirme la formule et la gestion de la masse des pages sans lien sortant.

**Choix et sensibilité du seuil.** Sans seuil, le rapport est dominé par des pages au PR minuscule ; PPR/PR divise par des valeurs proches de zéro et favorise le bruit de la queue de distribution. On retient **PPR ≥ 1/N** : une page en dessous est visitée depuis Nantes *moins* qu'un surfeur uniforme ne le ferait, et son ratio n'est pas significatif. Étude (6 174 257 pages) :

| Seuil | Facteur × 1/N | Pages conservées |
|--:|--:|--:|
| > 0 | 0 | 2 217 565 (36 %) |
| 1,620e-08 | 0,1 | 628 815 |
| **1,620e-07** | **1** | **184 610 (3,0 %)** |
| 1,620e-06 | 10 | 30 547 |
| 1,620e-05 | 100 | 3 566 |
| 1,620e-04 | 1000 | 391 |

Limite : ce choix reste conventionnel. Avec un seuil à 1/N, les pages du top se concentrent juste au-dessus du seuil de PR (~1,8e-07) ; un seuil plus haut (`--facteur 10` ou `100`) donnerait un classement différent, que nous n'avons pas analysé.

## Temps d'exécution (une seule machine)

Matériel : Intel Core i7-1260P (16 threads logiques), 14 Gio de RAM, SSD NVMe. Logiciel : Linux, **Python 3.14.4, Java OpenJDK 25.0.5.1, Spark 4.3.0 (Scala 2.13.18)**. Spark en **`local[2]`** (2 cœurs utilisés), 32 partitions, AQE désactivée, 20 itérations, 6 174 257 pages, 16 344 757 liens.

| Mode | Préparation (dans le programme) | 20 itérations | Par tour (moyenne) | Min – max par tour | Somme finale des rangs |
|---|--:|--:|--:|--:|--:|
| PR | 31,24 s | 351,70 s | 17,58 s | 13,99 – 21,85 s | 0,999999999999 |
| PPR | 32,42 s | 349,39 s | 17,47 s | 13,58 – 24,03 s | 1,000000000000 |

- La **préparation** mesurée ici (lecture des Parquets, degrés, partitionnement, cache, checkpoint initial) est **séparée** du temps par itération. Elle **n'inclut pas** la conversion initiale du TSV en Parquet (`prepare_graphe.py`), qui n'a pas été chronométrée pour cet échantillon.
- Écriture des rangs finaux : 4,40 s (PR) et 3,37 s (PPR).
- La somme des rangs reste égale à 1 à ~4e-12 près à chaque itération. La masse des pages sans lien sortant se stabilise vers 0,200 (PR) et 0,120 (PPR).
- La mémoire du driver était de 6 à 8 Go selon les essais, avec `spark.cleaner.periodicGC.interval=15s` ajouté pour limiter la croissance de la mémoire d'une itération à l'autre.

## Plan d'exécution d'une itération et partitionnement

Commande : `--show-plan` (plans de la première et de la dernière itération ; AQE désactivée, `autoBroadcastJoinThreshold=-1`). Extrait du plan d'agrégation (itération 1, `resultats/pr_plans.log`), sans les sous-plans de préparation :

```text
HashAggregate(keys=[source], functions=[sum(contribution)])
+- Exchange hashpartitioning(source, 32)                    <-- LE SEUL SHUFFLE de l'itération
   +- HashAggregate(keys=[source], functions=[partial_sum(contribution)])
      +- Union
         :- Project [destination AS source, rang / degre AS contribution]
         :  +- SortMergeJoin [source], [source], Inner       <-- jointure liens/rangs : AUCUN Exchange
         :     :- InMemoryTableScan [source, destination, degre]   (liens, caches, repartitionnes par source)
         :     +- Project [source, rang]
         :        +- Scan ExistingRDD [source, degre, rang]        (rangs, apres localCheckpoint)
         +- Project [-1 AS source, rang AS contribution]    (masse des pages sans lien sortant, cle -1)
            +- Filter (degre = 0)
               +- Scan ExistingRDD [source, degre, rang]
```

Le plan de mise à jour (`pages_degres` ⟕ contributions reçues) est une `SortMergeJoin LeftOuter` entre `InMemoryTableScan` et `Scan ExistingRDD`, également **sans `Exchange`**. Les `Sort` visibles sont locaux à chaque partition.

**Méthode (co-partitionnement).** Les DataFrames n'ont pas de `partitionBy` comme les RDD : on `repartition(32, "source")` à la fois les liens (porteurs de `degre`) et les rangs, puis on les met en cache (`MEMORY_AND_DISK`). La jointure liens/rangs se fait sur `source` : les deux côtés ont déjà le même partitionnement, donc pas de shuffle. Les contributions sont émises vers la page de destination ; leur regroupement (`groupBy(destination)`) est l'unique `Exchange` de l'itération. La masse des pages sans lien sortant est envoyée vers une clé fictive `-1` et sommée **dans la même agrégation** (pas de job supplémentaire).

**Coupure de la lignée.** À chaque tour, `localCheckpoint(eager=True)` matérialise les contributions reçues puis les nouveaux rangs : le plan est remplacé par un `Scan ExistingRDD`, il ne s'allonge donc pas d'une itération à l'autre. Preuve que le partitionnement est conservé : le plan de l'**itération 3** a la même forme que celui de l'itération 1 (un seul `Exchange`, aucun sous les jointures, rangs lus en `Scan ExistingRDD`). `localCheckpoint` stocke les blocs sur les exécuteurs : il n'offre pas de reprise après la perte d'un exécuteur (ce qu'un `checkpoint()` fiable sur stockage partagé permettrait, au prix de temps d'écriture).

**Précisions honnêtes.**
- Les `Exchange` visibles plus bas dans l'`InMemoryRelation` appartiennent au plan de **construction du cache** (`repartition` initial, jointure liens ⋈ degrés) : ils sont exécutés **une seule fois**, pas à chaque itération (mêmes `plan_id` aux itérations 1 et 3).
- `explain()` est statique. Les calculs annexes (somme des rangs, extraction de la masse des puits, tri du top 10) ajoutent de petites agrégations qui ne font pas partie de l'algorithme. Le nombre de shuffles **réellement exécutés**, relevé dans la Spark UI, n'est pas documenté ici.
- Le comportement avec AQE activée (`--aqe`) n'a pas été testé.

## Organisation du dépôt

```text
src/
  pagerank_wikipedia.py    # PR/PPR : --mode, --iterations, --partitions, --show-plan, --input, --output, --aqe
  prepare_graphe.py        # TSV découpé -> Parquet (liens, pages, degrés, titres)
  analyser_resultats.py    # top 20 PR / PPR / PPR÷PR avec titres + étude du seuil
  verifier_wikipedia10.py  # schémas et contrôle de Nantes
exemples/                  # graphe jouet de 6 pages (PR, PPR, ratio)
experiences/               # test_pr_shuffle.py, test_ppr_shuffle.py (20 000 liens, 20 itérations)
tests/                     # test_networkx.py ; test_formule_python.py (assertions)
scripts/                   # creer_echantillon_10pct.sh, fragmenter_complet.sh, benchmark.sh
docs/RESULTATS.md          # résultats détaillés
```

`data/`, `resultats/` et `.venv/` sont exclus de Git. Le programme termine par une ligne `RESULTAT;...` (temps, somme des rangs) facile à extraire des logs.

## Reproduire

Depuis la racine du dépôt :

```bash
python3 -m venv .venv && source .venv/bin/activate
python -m pip install -r requirements.txt        # pyspark==4.3.0, networkx==3.7

# 1. Données : placer enwiki.wikilink_graph.2018-03-01.csv.gz dans data/wiki/ (Zenodo 2539424)
bash scripts/creer_echantillon_10pct.sh           # échantillon de 10 % des liens (awk, srand(42))
python src/prepare_graphe.py --master "local[2]" --output data/wiki/parquet10b

# 2. Calcul (le même code pour PR et PPR)
spark-submit --master "local[2]" --driver-memory 6g \
  --conf spark.cleaner.periodicGC.interval=15s \
  src/pagerank_wikipedia.py --mode pr  --iterations 20 --partitions 32 \
  --input data/wiki/parquet10 --output resultats/pr_10pct_20
spark-submit --master "local[2]" --driver-memory 6g \
  --conf spark.cleaner.periodicGC.interval=15s \
  src/pagerank_wikipedia.py --mode ppr --iterations 20 --partitions 32 \
  --input data/wiki/parquet10 --output resultats/ppr_10pct_20

# 3. Classements
spark-submit --master "local[2]" --driver-memory 4g src/analyser_resultats.py \
  --pr resultats/pr_10pct_20 --ppr resultats/ppr_10pct_20 \
  --titres data/wiki/parquet10b/titres --sortie-md resultats/classements_10pct.md
```

Notes : (i) les calculs lisent `data/wiki/parquet10` (16 344 757 liens) et les **titres** viennent d'une préparation refaite (`parquet10b`, lecture TSV avec `quote=""` car des titres contiennent des guillemets) ; les titres des pages classées sont tous présents. (ii) Le sujet demande de ne pas lire le `.gz` directement avec Spark (non découpable) : `fragmenter_complet.sh` découpe le graphe **complet** en fragments TSV pour une lecture parallèle sur un cluster. (iii) `scripts/benchmark.sh` automatise PR puis PPR sur un cluster Standalone (un exécuteur par nœud, 32 vCPU maximum) ; il n'a **pas** été exécuté faute de cluster.

## Limites

- **Échantillon de 10 % des liens**, pas le graphe complet de 2018 : classements non transposables tels quels au Wikipédia complet. L'échantillon dépend de l'implémentation d'`awk`.
- **Pas de benchmark 2 / 4 / 6 nœuds** : aucun cluster n'était disponible. Les temps ci-dessus viennent d'une seule machine en `local[2]` ; ils ne mesurent ni la scalabilité horizontale ni le coût réseau des shuffles.
- Prétraitement TSV → Parquet non chronométré pour l'échantillon ; Spark UI (shuffles réellement exécutés) et AQE non documentés.
- **Bonus** (instantané 2008) non réalisé.
- Le seuil 1/N du rapport PPR/PR est un choix conventionnel (étude de sensibilité sur les effectifs seulement).
- Aucun essai de répétition des mesures : les temps par itération varient de ±20 % environ d'un tour à l'autre (voir min–max).

## Références

Brin & Page (1998) ; Page, Brin, Motwani & Winograd (1999) ; Haveliwala (2002) ; Gleich (2015) ; Zaharia et al., RDD (NSDI 2012) ; Armbrust et al., Spark SQL (SIGMOD 2015) ; Consonni, Laniado & Montresor, WikiLinkGraphs (ICWSM 2019, doi:10.5281/zenodo.2539424).