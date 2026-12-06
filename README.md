# PageRank et PageRank personnalisé sur Wikipédia (2026–2027)

**Projet — Large Scale Data Management (Pascal Molli)**

**Groupe : Louis Boulanger, Hugo Piard, Christopher Chiaberge** — Dépôt : https://github.com/LuisBlg/PageRank2026

Ce dépôt implémente à la main, uniquement avec l'API **DataFrames PySpark** (sans RDD dans le code applicatif ni GraphFrames), le **PageRank (PR)** et le **PageRank personnalisé (PPR) depuis la page Nantes** (`ID = 67453`) sur le graphe complet des liens de Wikipédia en anglais (WikiLinkGraphs, instantané du 1er mars 2018 : **13 685 337 pages** et **163 380 007 liens**).

## Algorithme

Pour chaque page $p$ et chacune des **20 itérations** (initialisation $r^{(0)} = v$) :

```
r_nouveau(p) = (1 - d) * v(p) + d * ( somme_{u -> p} r(u) / deg(u) + v(p) * D )
d = 0,85 ; D = somme des rangs des pages sans lien sortant

```

* **PR** : $v(p) = 1/N$ pour toutes les pages (sources et destinations).

* **PPR Nantes** : $v(67453) = 1$, et $v(p) = 0$ pour toute autre page.

* **Conservation de la masse** : la somme des rangs est contrôlée à chaque itération (`assert abs(somme - 1.0) < 1e-7`) et vaut `1.000000000000` à l'issue des 20 itérations sur tous les runs.

**Validation de la formule.** Le script `tests/test_formule_python.py` réimplémente la formule en Python pur et la compare à `networkx.pagerank` (PR et PPR) sur un graphe de test ; l'écart maximal à convergence est de l'ordre de $10^{-14}$ ($\approx 3 \times 10^{-8}$ en PR et $\approx 4 \times 10^{-7}$ en PPR à 20 itérations). Une première exécution sur un échantillon de 10 % des liens (`16 344 757` liens, `6 174 257` pages) a permis de valider le pipeline avant le passage à l'échelle sur le graphe complet.

## Résultats sur le graphe complet (Wikipédia EN, 1er mars 2018)

### Top 20 du PageRank classique — le centre de Wikipédia

| \# | Page | ID | PR | PPR | PPR/PR | 
| ----- | ----- | ----- | ----- | ----- | ----- | 
| 1 | United States | 3434750 | 1.415e-03 | 1.038e-03 | 0.733 | 
| 2 | World War II | 32927 | 6.551e-04 | 1.061e-03 | 1.62 | 
| 3 | United Kingdom | 31717 | 6.188e-04 | 8.073e-04 | 1.3 | 
| 4 | Germany | 11867 | 5.575e-04 | 8.251e-04 | 1.48 | 
| 5 | The New York Times | 30680 | 5.273e-04 | 4.178e-04 | 0.792 | 
| 6 | Association football | 10568 | 5.261e-04 | 2.252e-04 | 0.428 | 
| 7 | List of sovereign states | 68253 | 5.239e-04 | 1.661e-04 | 0.317 | 
| 8 | Race and ethnicity in the United States Census | 273285 | 5.002e-04 | 1.393e-04 | 0.279 | 
| 9 | India | 14533 | 4.917e-04 | 2.982e-04 | 0.607 | 
| 10 | Canada | 5042916 | 4.687e-04 | 5.375e-04 | 1.15 | 
| 11 | New York City | 645042 | 4.434e-04 | 3.243e-04 | 0.731 | 
| 12 | Animal | 11039790 | 4.123e-04 | 7.788e-05 | 0.189 | 
| 13 | Catholic Church | 606848 | 4.095e-04 | 5.752e-04 | 1.4 | 
| 14 | China | 5405 | 4.064e-04 | 3.218e-04 | 0.792 | 
| 15 | Australia | 4689264 | 3.971e-04 | 2.580e-04 | 0.65 | 
| 16 | Italy | 14532 | 3.876e-04 | 6.887e-04 | 1.78 | 
| 17 | London | 17867 | 3.850e-04 | 5.575e-04 | 1.45 | 
| 18 | Japan | 15573 | 3.827e-04 | 2.359e-04 | 0.616 | 
| 19 | Russia | 25391 | 3.798e-04 | 2.404e-04 | 0.633 | 
| 20 | England | 9316 | 3.797e-04 | 5.858e-04 | 1.54 | 

**Commentaire.** L'article **United States** domine largement le graphe avec un PR de $1{,}415 \times 10^{-3}$, soit plus de **2,1 fois** celui du deuxième (**World War II**, $6{,}551 \times 10^{-4}$). Le reste du classement rassemble les grands pays (Royaume-Uni, Allemagne, Inde, Canada, Chine, Australie, Italie, Japon, Russie, Angleterre), des métropoles mondiales (New York, Londres) et des entités transversales vers lesquelles convergent massivement les infoboxes et articles thématiques (*The New York Times*, *Association football*, *List of sovereign states*, *Animal*, *Catholic Church*).

### Top 20 du PPR depuis Nantes

| \# | Page | ID | PR | PPR | PPR/PR | 
| ----- | ----- | ----- | ----- | ----- | ----- | 
| 1 | Nantes | 67453 | 1.082e-05 | 1.522e-01 | 1.41e+04 | 
| 2 | Departments of France | 38523 | 2.035e-04 | 1.909e-03 | 9.38 | 
| 3 | Communes of France | 410219 | 1.936e-04 | 1.691e-03 | 8.74 | 
| 4 | Paris | 22989 | 2.580e-04 | 1.222e-03 | 4.74 | 
| 5 | World War II | 32927 | 6.551e-04 | 1.061e-03 | 1.62 | 
| 6 | Loire-Atlantique | 90579 | 3.423e-06 | 1.047e-03 | 306 | 
| 7 | Loire | 31464821 | 8.835e-06 | 1.040e-03 | 118 | 
| 8 | United States | 3434750 | 1.415e-03 | 1.038e-03 | 0.733 | 
| 9 | Brittany | 38748 | 2.270e-05 | 8.418e-04 | 37.1 | 
| 10 | Pays de la Loire | 198748 | 7.271e-06 | 8.362e-04 | 115 | 
| 11 | Germany | 11867 | 5.575e-04 | 8.251e-04 | 1.48 | 
| 12 | United Kingdom | 31717 | 6.188e-04 | 8.073e-04 | 1.3 | 
| 13 | Communes of the Loire-Atlantique department | 196444 | 1.187e-06 | 7.648e-04 | 644 | 
| 14 | Prefectures in France | 74493 | 1.221e-05 | 7.195e-04 | 58.9 | 
| 15 | Italy | 14532 | 3.876e-04 | 6.887e-04 | 1.78 | 
| 16 | Marseille | 40888948 | 3.237e-05 | 6.808e-04 | 21 | 
| 17 | Latin | 17730 | 3.098e-04 | 6.648e-04 | 2.15 | 
| 18 | Nantes Metropolis | 1570341 | 2.660e-07 | 6.444e-04 | 2.42e+03 | 
| 19 | French Revolution | 11188 | 8.152e-05 | 6.378e-04 | 7.82 | 
| 20 | Spain | 26667 | 3.048e-04 | 5.994e-04 | 1.97 | 

**Commentaire.** La page **Nantes** concentre **15,22 %** de la masse totale : $0{,}15$ vient de la téléportation, et les $\approx 0{,}0022$ restants des liens entrants vers Nantes (2 769 pages y renvoient) et de la masse des pages sans lien sortant, qui revient elle aussi sur `67453`. Viennent ensuite les entités administratives et géographiques immédiatement liées à la ville (*Departments of France*, *Communes of France*, *Paris*, *Loire-Atlantique*, *Loire*, *Brittany*, *Pays de la Loire*, *Nantes Metropolis*). Toutefois, des hubs mondiaux à très fort PR comme **World War II** ($1{,}061 \times 10^{-3}$), **United States** ($1{,}038 \times 10^{-3}$), **Germany** ou **United Kingdom** se hissent dans le top 15 : le PPR brut mélange la proximité avec Nantes et la centralité globale sur Wikipédia.

### Top 20 du rapport PPR / PR

**Critères de sélection.** Deux filtres sont appliqués avant de classer par PPR/PR :

* **PPR(p) ≥ 1/N = 7,307e-8** ($N = 13\,685\,337$) : le seuil demandé par le sujet sur le PPR. Une page n'est retenue que si le surfeur partant de Nantes la visite au moins aussi souvent qu'un surfeur uniforme. Il conserve 876 341 pages (6,4 % du graphe).

* **PR(p) ≥ 1/N** : un plancher sur le dénominateur, ajouté après diagnostic (voir la sous-section *Diagnostic du classement sans plancher de PR*). Il écarte 63 331 pages et en laisse 813 010. Toute page reçoit au moins $(1-d)/N \approx 1{,}096 \times 10^{-8}$ par téléportation : un PR proche de cette valeur signale une page qui n'a presque aucun lien entrant, et le rapport PPR/PR y est instable.

| \# | Page | ID | PR | PPR | PPR/PR | deg. entrant |
|--:|---|--:|--:|--:|--:|--:|
| 1 | Nantes | 67453 | 1.082e-05 | 1.522e-01 | 1.41e+04 | 2769 |
| 2 | Bouguenais | 2055662 | 7.537e-08 | 2.484e-04 | 3.3e+03 | 17 |
| 3 | Jules Verne Museum | 19268328 | 7.320e-08 | 2.249e-04 | 3.07e+03 | 8 |
| 4 | Donatian and Rogatian | 32745703 | 7.632e-08 | 2.309e-04 | 3.03e+03 | 15 |
| 5 | Jeanne Cherhal | 19004943 | 7.498e-08 | 2.249e-04 | 3e+03 | 28 |
| 6 | Natural History Museum of Nantes | 24572151 | 8.002e-08 | 2.379e-04 | 2.97e+03 | 8 |
| 7 | Nantes-Atlantic National College of Veterinary Medicine, Food Science and Engineering | 41743685 | 7.460e-08 | 2.211e-04 | 2.96e+03 | 8 |
| 8 | Orvault | 5147379 | 8.268e-08 | 2.440e-04 | 2.95e+03 | 19 |
| 9 | Langoustine | 856433 | 7.511e-08 | 2.212e-04 | 2.95e+03 | 16 |
| 10 | Day Off (film) | 43317852 | 8.391e-08 | 2.428e-04 | 2.89e+03 | 13 |
| 11 | Musée Dobrée | 30440261 | 7.800e-08 | 2.245e-04 | 2.88e+03 | 10 |
| 12 | Petit-Beurre | 45360778 | 8.377e-08 | 2.408e-04 | 2.87e+03 | 9 |
| 13 | Championnat de France de Futsal | 23562776 | 8.112e-08 | 2.282e-04 | 2.81e+03 | 10 |
| 14 | Tours–Saint-Nazaire railway | 30404652 | 8.412e-08 | 2.311e-04 | 2.75e+03 | 12 |
| 15 | Lola (1961 film) | 7195808 | 9.150e-08 | 2.513e-04 | 2.75e+03 | 32 |
| 16 | Hermine de Nantes Atlantique | 55105329 | 8.406e-08 | 2.239e-04 | 2.66e+03 | 29 |
| 17 | Battle of Nantes | 16104271 | 8.813e-08 | 2.304e-04 | 2.61e+03 | 19 |
| 18 | Orchestre national des Pays de la Loire | 18192769 | 8.899e-08 | 2.319e-04 | 2.61e+03 | 14 |
| 19 | Une chambre en ville | 16733391 | 9.633e-08 | 2.482e-04 | 2.58e+03 | 30 |
| 20 | Jean-Loup Hubert | 50937969 | 8.755e-08 | 2.239e-04 | 2.56e+03 | 29 |

**Commentaire.**

* **Pages propres à Nantes.** Le haut du classement ne contient que des pages liées à Nantes et à son agglomération : communes de la métropole (*Bouguenais*, *Orvault*), musées (*Jules Verne Museum*, *Natural History Museum of Nantes*, *Musée Dobrée*), institutions (*Nantes-Atlantic National College of Veterinary Medicine, Food Science and Engineering*, *Orchestre national des Pays de la Loire*), personnalité et œuvres (*Jeanne Cherhal*, *Lola (1961 film)*, *Une chambre en ville*), histoire (*Battle of Nantes*, *Donatian and Rogatian*), sport (*Hermine de Nantes Atlantique*, *Championnat de France de Futsal*), transport (*Tours–Saint-Nazaire railway*) et produits locaux (*Petit-Beurre*). Aucun des hubs mondiaux des deux classements précédents (*United States*, *Germany*, *World War II*…) n'apparaît. Quelques entrées sont moins évidentes (*Langoustine*, *Day Off (film)*) : le rapport mesure l'atteignabilité depuis Nantes, pas la pertinence locale.

* **Ordres de grandeur.** Hors Nantes, ces pages ont un degré entrant de 8 à 32, un PPR de 2,21 à 2,51e-4 et un PR de 7,3 à 9,6e-8, donc juste au-dessus du plancher.

* **Limite.** Comme le rapport décroît avec le PR, le classement favorise mécaniquement les pages proches du plancher. Le choix de 1/N est une convention : un plancher plus haut (5/N conserverait 318 763 pages) donnerait une liste de pages plus établies. Nous n'avons pas calculé ce top 20.

* **Robustesse au seuil sur le PPR.** Avec le plancher de PR, le top 20 est **identique** que l'on impose PPR ≥ 1/N (813 010 pages) ou PPR ≥ 10/N (132 805 pages). Le haut du classement est donc déterminé par le plancher de PR, pas par le seuil sur le PPR.

* **Contraste avec le PR :** parmi les pages du top 20 PR, **United States** obtient un ratio de $0{,}733$ (moins visitée depuis Nantes qu'un surfeur uniforme), alors que **Italy** ($1{,}78$), **World War II** ($1{,}62$), **England** ($1{,}54$), **Germany** ($1{,}48$) et **London** ($1{,}45$) sont surreprésentées autour de Nantes. Le PPR brut mélange proximité et centralité ; le rapport PPR/PR retire la centralité globale.

#### Diagnostic du classement sans plancher de PR

Un premier classement, avec le seul seuil PPR ≥ 1/N, plaçait en tête des pages inattendues. Le script `src/diagnostic_ratio.py` (sortie : `resultats/diagnostic_ratio.log`) explique pourquoi.

| \# | Page | ID | PR | PPR | PPR/PR | deg. entrant |
|--:|---|--:|--:|--:|--:|--:|
| 1 | Nantes | 67453 | 1.082e-05 | 1.522e-01 | 1.41e+04 | 2769 |
| 2 | Brittany (region) | 2426951 | 2.672e-08 | 2.211e-04 | 8.28e+03 | 1 |
| 3 | Château des Ducs de Bretagne | 15757179 | 2.672e-08 | 2.211e-04 | 8.28e+03 | 1 |
| 4 | Ile de Nantes | 34872912 | 2.672e-08 | 2.211e-04 | 8.28e+03 | 1 |
| 5 | West France | 18002187 | 2.817e-08 | 2.212e-04 | 7.85e+03 | 2 |
| 6 | Passage Pommeraye | 3126238 | 2.857e-08 | 2.235e-04 | 7.82e+03 | 5 |
| 7 | Coupes de France | 41532084 | 2.853e-08 | 2.212e-04 | 7.75e+03 | 2 |
| 8 | Palais de la Bourse (Nantes) | 27729729 | 3.139e-08 | 2.358e-04 | 7.51e+03 | 4 |
| 9 | Cantons of Nantes | 54412906 | 2.956e-08 | 2.217e-04 | 7.5e+03 | 3 |
| 10 | Paul-Louis Rossi | 24309540 | 3.025e-08 | 2.213e-04 | 7.32e+03 | 3 |
| 11 | Fouace | 42457253 | 3.108e-08 | 2.212e-04 | 7.12e+03 | 3 |
| 12 | Île de Nantes | 32688942 | 6.123e-08 | 4.109e-04 | 6.71e+03 | 7 |
| 13 | Tour Bretagne | 24437379 | 3.569e-08 | 2.279e-04 | 6.38e+03 | 6 |
| 14 | Johanna Rolland | 47475651 | 3.856e-08 | 2.402e-04 | 6.23e+03 | 6 |
| 15 | Order of the Ladies of the Cord | 37841509 | 3.663e-08 | 2.225e-04 | 6.08e+03 | 4 |
| 16 | Estuaire (biennale) | 11586986 | 3.681e-08 | 2.235e-04 | 6.07e+03 | 7 |
| 17 | A Little Tour in France | 3379422 | 3.697e-08 | 2.213e-04 | 5.99e+03 | 7 |
| 18 | Timeline of Nantes | 45138510 | 3.859e-08 | 2.214e-04 | 5.74e+03 | 6 |
| 19 | École de design Nantes Atlantique | 40827317 | 4.417e-08 | 2.319e-04 | 5.25e+03 | 4 |
| 20 | Piriac-sur-Mer | 15810211 | 4.322e-08 | 2.265e-04 | 5.24e+03 | 7 |

* **Les 19 pages autres que Nantes ont toutes un PR inférieur à 1/N.** Leur PR est compris entre 2,7e-8 et 6,1e-8 (contre 1/N = 7,3e-8) et elles ont au plus 7 liens entrants. Leur PPR est voisin de 2,2e-4 (de 2,21 à 2,40e-4, hormis *Île de Nantes* : 4,11e-4), c'est-à-dire proche du maximum atteignable avec un seul lien entrant depuis Nantes.

* **Les trois premières n'ont qu'un seul lien entrant, venu de Nantes :**

| Page | ID | Seule page qui y renvoie |
|---|--:|---|
| Ile de Nantes | 34872912 | Nantes (67453) ← Nantes |
| Château des Ducs de Bretagne | 15757179 | Nantes (67453) ← Nantes |
| Brittany (region) | 2426951 | Nantes (67453) ← Nantes |

  Leur PPR vaut exactement $0{,}85 \times 0{,}1522 / 585 \approx 2{,}211 \times 10^{-4}$ ($585$ est le degré sortant de Nantes) et leur PR $0{,}85 \times 1{,}082 \times 10^{-5} / 585 + (0{,}15 + 0{,}85\,D)/N \approx 2{,}672 \times 10^{-8}$ avec $D \approx 6{,}6 \times 10^{-4}$ (masse sans sortie observée à l'itération 3 d'un test à 3 itérations). Leur rapport, $8{,}28 \times 10^{3}$, est le maximum atteignable par une page à un seul lien entrant depuis Nantes : l'ordre entre elles est arbitraire.

* **Ce sont très probablement des titres alternatifs (redirections) restés comme nœuds distincts.** Les pages qui portent le même titre à la casse et aux accents près existent séparément, avec bien plus de liens entrants :

| Titre | ID | PR | deg. entrant |
|---|--:|--:|--:|
| Château des ducs de Bretagne | 12481780 | 3.645e-07 | 26 |
| Château des Ducs de Bretagne | 15757179 | 2.672e-08 | 1 |
| Chateau des ducs de Bretagne | 16361232 | 1.225e-08 | 1 |
| Chateau des Ducs de Bretagne | 16550123 | 1.502e-08 | 2 |
| | | | |
| École de design Nantes Atlantique | 40827317 | 4.417e-08 | 4 |
| Ecole de design Nantes Atlantique | 43926356 | 1.838e-08 | 1 |
| | | | |
| Île de Nantes | 32688942 | 6.123e-08 | 7 |
| Ile de Nantes | 34872912 | 2.672e-08 | 1 |
| | | | |

  Le sujet précise que les redirections sont déjà résolues ; ces nœuds montrent qu'elles ne le sont pas toutes dans l'instantané. Nous n'avons pas modifié le graphe : ces pages sont écartées par le plancher de PR.

* **L'artefact concerne le haut du classement, pas l'ensemble des pages retenues :** parmi les 876 341 pages conservées par le seuil PPR, seules 1,1 % ont un seul lien entrant.

| Degré entrant | Pages | Part |
|---|--:|--:|
| <= 1 | 9879 | 1.1 % |
| <= 2 | 22767 | 2.6 % |
| <= 5 | 72838 | 8.3 % |
| <= 10 | 165922 | 18.9 % |

**Justification et sensibilité des seuils.** Sans aucun filtre, le ratio PPR/PR est dominé par la queue de distribution où $\text{PR}(p) \approx 1{,}1 \times 10^{-8}$ (pages sans lien entrant) génère des ratios artificiels. Le seuil sur le PPR écarte les pages que le surfeur partant de Nantes atteint rarement, mais, comme le montre le diagnostic, il n'élimine pas les pages à un seul lien entrant (leur PPR, environ $3\,000/N$, dépasse même $1000/N$). C'est le plancher de PR qui les écarte.

| Facteur ($\times 1/N$) | Seuil PPR | Pages conservées | Part du graphe | 
| ----- | ----- | ----- | ----- | 
| 0 | `> 0` | 7 805 674 | 57,0 % | 
| 0,1 | `7.307e-09` | 3 039 348 | 22,2 % | 
| **1** | **`7.307e-08`** | **876 341** | **6,4 %** | 
| 10 | `7.307e-07` | 137 653 | 1,0 % | 
| 100 | `7.307e-06` | 12 501 | 0,09 % | 
| 1000 | `7.307e-05` | 846 | 0,006 % | 

Plancher sur le PR, à PPR ≥ 1/N :

| Plancher PR ($\times 1/N$) | Valeur | Pages conservées | Part du graphe |
|--:|--:|--:|--:|
| 0 | 0.000e+00 | 876341 | 6.40 % |
| 0.5 | 3.654e-08 | 860439 | 6.29 % |
| 1 | 7.307e-08 | 813010 | 5.94 % |
| 2 | 1.461e-07 | 661413 | 4.83 % |
| 5 | 3.654e-07 | 318763 | 2.33 % |
| 10 | 7.307e-07 | 156498 | 1.14 % |

## Passage à l'échelle sur Google Cloud Dataproc (2, 4 et 6 nœuds)

### Infrastructure et paramètres fixes

* **Plateforme :** Google Cloud Dataproc (région `europe-west9`, Paris), **Spark 3.5.3**, image Dataproc `2.2.90-debian12` (relevée sur le cluster d'analyse ; l'image n'était pas fixée à la création des clusters, c'est l'image par défaut qui a été utilisée), stockage des données sur Google Cloud Storage (`gs://pagerank-2026-data`).

* **Machines :** 1 nœud maître `n2-standard-4` (4 vCPU, 16 Go RAM) et $N \in \{2, 4, 6\}$ workers `n2-highmem-4` (4 vCPU, 32 Go RAM chacun).

* **Exécuteurs Spark :** allocation dynamique désactivée (`spark.dynamicAllocation.enabled=false`) pour éviter toute perte de blocs `localCheckpoint` ; `spark.executor.instances = 2N` (`2 cores`, `10g` heap, `2g` overhead par exécuteur), soit **4, 8 et 12 exécuteurs demandés**.

* **Partitionnement constant :** **96 partitions** pour toutes les configurations (divisible par 8, 16 et 24 cœurs workers) et AQE désactivée (`--aqe` non activé).

### Conversion préalable `.gz` → Parquet (`prepare_graphe.py`)

L'archive brute `enwiki.wikilink_graph.2018-03-01.csv.gz` (2,23 Gio, format gzip non découpable) a été convertie une seule fois sur un cluster de 2 workers (`pr-test`) avec `.repartition(96)` avant écriture des liens :

* **Durée totale du job Dataproc (`prepare_graphe.py`) :** **15 min 22 s** (`921,8 s`, de `13:12:12` à `13:27:34` UTC).

* **Volume généré :** 96 fichiers Parquet dans `liens/` (`163 380 007` arêtes), plus `pages/` (`13 685 337` sommets), `degres/` et `titres/`.

### Temps d'exécution des benchmarks (20 itérations)

| Algorithme | Workers (`n2-highmem-4`) | Executors demandés (`2 vCPU`) | Préparation (s) | Total 20 itérations (s) | Temps moyen / tour (s) | Accélération / tour (vs 2n) | 
| ----- | ----- | ----- | ----- | ----- | ----- | ----- | 
| **PageRank (PR)** | 2 | 4 | 88,64 | 794,67 | 39,73 | $1{,}00\times$ | 
| **PageRank (PR)** | 4 | 8 | 68,64 | 502,85 | 25,14 | $1{,}58\times$ | 
| **PageRank (PR)** | 6 | 12 | 60,17 | 432,56 | 21,63 | $1{,}84\times$ | 
| **PPR (Nantes)** | 2 | 4 | 86,04 | 859,54 | 42,98 | $1{,}00\times$ | 
| **PPR (Nantes)** | 4 | 8 | 64,27 | 506,65 | 25,33 | $1{,}70\times$ | 
| **PPR (Nantes)** | 6 | 12 | 56,46 | 378,24 | 18,91 | $2{,}27\times$ | 

*(Écriture des rangs finaux sur GCS :* $\approx 7{,}7$ *à* $9{,}9\text{ s}$ *selon la taille du cluster.)*

**Analyse de la scalabilité.**

* **Passage de 2 à 4 workers (**$\times 2$ **ressources) :** le temps par itération chute de `39,73 s` à `25,14 s` en PR ($1{,}58\times$) et de `42,98 s` à `25,33 s` en PPR ($1{,}70\times$).

* **Passage de 2 à 6 workers (**$\times 3$ **ressources) :** l'accélération atteint $1{,}84\times$ en PR (`21,63 s/tour`) et $2{,}27\times$ en PPR (`18,91 s/tour`).

* **Causes de l'accélération sous-linéaire.** Nous ne l'avons pas profilée ; les causes plausibles sont : (i) des coûts fixes par itération, car chaque tour lance plusieurs jobs Spark (deux `localCheckpoint(eager=True)`, la lecture de la masse des puits avec `.first()`, la somme de contrôle) dont le coût de planification et de synchronisation ne diminue pas avec le nombre de nœuds ; (ii) le shuffle d'agrégation des 163 millions de contributions, limité par le réseau, et le tri local des contributions avant la jointure de mise à jour ; (iii) un éventuel déséquilibre des partitions dû aux pages à très fort degré entrant (par exemple *United States*), dont la partition devient la plus lente.

* **Bruit de mesure.** Chaque configuration est mesurée une seule fois, avec une variation d'environ $\pm 15\,\%$ d'un tour à l'autre. L'écart entre PR et PPR à 6 nœuds ($1{,}84\times$ contre $2{,}27\times$) est de cet ordre et n'est pas interprété.

## Plan d'exécution d'une itération et partitionnement

Extrait simplifié (les sous-arbres `InMemoryRelation`, qui décrivent la préparation exécutée une seule fois lors de la mise en cache, sont omis) du plan physique réel enregistré sur le cluster à 6 nœuds (`resultats/pr_6n.log`, `--show-plan`, `partitions=96`, AQE désactivée) :

```
=== PLAN AGREGATION (iteration 1) ===
*(6) HashAggregate(keys=[source#248L], functions=[sum(contribution#249)])
+- Exchange hashpartitioning(source#248L, 96), ENSURE_REQUIREMENTS, [plan_id=291]   <-- SEUL SHUFFLE de l'itération
   +- *(5) HashAggregate(keys=[source#248L], functions=[partial_sum(contribution#249)])
      +- Union
         :- *(3) Project [destination#1L AS source#248L, (rang#195 / cast(degre#10L as double)) AS contribution#249]
         :  +- *(3) SortMergeJoin [source#0L], [source#6L], Inner                    <-- jointure liens/rangs : AUCUN Exchange
         :     :- *(1) Filter isnotnull(source#0L)
         :     :  +- InMemoryTableScan [source#0L, destination#1L, degre#10L]         (liens cachés, partitionnés par source)
         :     +- *(2) Project [source#6L, rang#195]
         :        +- *(2) Filter isnotnull(source#6L)
         :           +- *(2) Scan ExistingRDD[source#6L,degre#18L,rang#195]           (rangs après localCheckpoint)
         +- *(4) Project [-1 AS source#252L, rang#258 AS contribution#253]          (masse des puits sur clé -1)
            +- *(4) Filter (degre#257L = 0)
               +- *(4) Scan ExistingRDD[source#256L,degre#257L,rang#258]

=== PLAN MISE A JOUR (iteration 1) ===
*(2) Project [source#6L, degre#18L, (1.0960636190398527E-8 + (0.85 * (coalesce(recu#264, 0.0) + 8.767225157180713E-11))) AS rang#351]
+- *(2) SortMergeJoin [source#6L], [source#248L], LeftOuter                          <-- mise à jour : AUCUN Exchange
   :- InMemoryTableScan [source#6L, degre#18L]
   +- *(1) Sort [source#248L ASC NULLS FIRST], false, 0
      +- *(1) Filter (isnotnull(source#248L) AND NOT (source#248L = -1))
         +- *(1) Scan ExistingRDD[source#248L,recu#264]

```

* **Co-partitionnement et suppression des shuffles sur les jointures :** avant la boucle, les tables `liens` et `pages_degres` sont partitionnées par `repartition(96, "source")` et mises en cache (`MEMORY_AND_DISK`), tout comme le vecteur initial des rangs. Lors de chaque itération, la jointure `SortMergeJoin` entre `liens` et `rangs` sur `source` s'exécute **localement, sans `Exchange` ni `Sort`** : le cache et le résultat du `localCheckpoint` conservent le partitionnement et l'ordre par `source` de leur calcul d'origine, et Spark les reconnaît comme déjà conformes. Dans la jointure de mise à jour, seule la table des contributions reçues subit un `Sort` local, sans `Exchange`. L'unique shuffle de l'itération est `Exchange hashpartitioning(source, 96)`, qui regroupe les contributions vers leurs pages de destination (ainsi que la masse des pages sans lien sortant via la clé fictive `-1`). Les `Exchange` visibles sous `InMemoryRelation` appartiennent à la préparation des tables, exécutée une fois, pas à chaque itération.

* **Un seul shuffle par itération, sur l'algorithme.** La somme de contrôle des rangs (`rangs.agg(sum)`) ajoute un petit `Exchange` vers une seule partition, d'un volume négligeable, qui ne fait pas partie du calcul.

* **Coupure de la lignée :** `localCheckpoint(eager=True)` matérialise les contributions puis les nouveaux rangs à chaque tour sous forme de `Scan ExistingRDD`. Les plans des itérations 1 et 3, enregistrés dans `resultats/pr_2n_3it_noaqe.log`, ont exactement la même structure ; seuls changent les identifiants d'expressions (`source#248L` devient `source#578L`, `rang#195` devient `rang#516`) et les `plan_id`.

### Captures de la Spark UI

Captures prises sur le test de 3 itérations en PR (cluster de 2 workers, AQE désactivée, 96 partitions), et non sur les benchmarks de 2, 4 et 6 nœuds.

**Exécuteurs.** Les 4 exécuteurs demandés (`spark.executor.instances = 4`) ont bien été alloués : 2 par worker (`pr-analyse-w-0` et `pr-analyse-w-1`), 2 cœurs chacun, soit 8 cœurs au total (`Active(5)` inclut le driver). Sur l'ensemble de l'application, la Spark UI indique 18,1 Gio lus en entrée et 5,3 Gio de shuffle lus et écrits.

![Spark UI, onglet Executors](docs/img/spark_ui_executors.png)

**Jointure de mise à jour (itération 3).** Le plan texte de la requête contient la ligne suivante : le résultat du `localCheckpoint` garde son partitionnement par `source` en 96 partitions.

```
Arguments: [source#578L, recu#594], MapPartitionsRDD[133] at localCheckpoint at NativeMethodAccessorImpl.java:0, ExistingRDD, hashpartitioning(source#578L, 96)
```

Dans le schéma, la jointure `SortMergeJoin` (en bas) reçoit le cache `InMemoryTableScan` (13 685 337 pages) et les contributions reçues (`Scan ExistingRDD`, `Filter`, `Sort`) **sans aucun `Exchange` entre les deux** ; le `Sort` ne déborde pas sur disque (`spill size` : 0,0 B). Les `Exchange` du haut du schéma appartiennent à la construction du cache (`InMemoryRelation`), exécutée une seule fois, et non à chaque itération.

![Spark UI, onglet SQL : jointure de mise à jour](docs/img/spark_ui_sql_mise_a_jour.png)

**Stages.** Liste des 41 stages du test. Chaque itération enchaîne des stages de matérialisation (`localCheckpoint`) et de courts stages `first` (lecture de la masse des puits) ; ce sont les stages de matérialisation qui lisent et écrivent les données de shuffle, de l'ordre du Go.

![Spark UI, onglet Stages](docs/img/spark_ui_stages.jpeg)

### Effet de l'AQE (Adaptive Query Execution)

Le sujet signale que l'AQE peut changer le plan. Test sur le graphe complet, cluster de 2 workers, 3 itérations, PR, avec (`--aqe`) et sans AQE (logs : `resultats/pr_2n_3it_noaqe.log` et `resultats/pr_2n_3it_aqe.log`) :

| | AQE désactivée | AQE activée | 
| ----- | ----- | ----- | 
| `Exchange` par itération (plans affichés) | **1** (agrégation) | **3** (agrégation + côté rangs de la jointure d'agrégation + côté contributions de la jointure de mise à jour) | 
| Préparation (s) | 78,82 | 79,68 | 
| Durée des itérations 1, 2, 3 (s) | 41,41 ; 46,26 ; 47,32 | 39,53 ; 44,62 ; 46,36 | 
| Temps moyen / tour (s) | 45,00 | 43,50 | 
| Rangs du top 10 | identiques | identiques (écarts relatifs d'au plus $10^{-15}$) | 

Avec l'AQE, le plan est enveloppé dans un `AdaptiveSparkPlan` et les `Scan ExistingRDD` issus du checkpoint sont précédés d'un `Sort` **et d'un `Exchange hashpartitioning(source, 96)`** : le partitionnement conservé par le checkpoint n'est visiblement plus reconnu, et la propriété « un seul shuffle par itération » n'est plus garantie. Les temps par tour restent comparables (43,5 s contre 45,0 s, dans la marge de variation) ; nous n'avons pas mesuré le coût propre de ces `Exchange` supplémentaires. C'est pour obtenir un plan stable que les benchmarks ont été réalisés avec l'AQE désactivée. Ces temps ne sont pas comparables à ceux du tableau principal (3 itérations seulement). Le plan AQE affiché porte la mention `isFinalPlan=false` : il s'agit du plan avant exécution, et le plan finalement exécuté se lit dans l'onglet SQL de la Spark UI.

## Bonus : évolution dans le temps (instantané du 1er mars 2008)
 
Question : le centre de Wikipédia et le voisinage de Nantes ont-ils changé entre 2008 et 2018 ?
 
**Méthode.** Les mêmes scripts que pour 2018, sans modification : `prepare_graphe.py`, puis `pagerank_wikipedia.py` (PR et PPR, 20 itérations, 96 partitions, AQE désactivée), puis `analyser_resultats.py`. L'instantané est `enwiki.wikilink_graph.2008-03-01.csv.gz`. Les pages sont comparées par **identifiant** et par **position**, pas par valeur brute, car le nombre de pages N change. La somme des rangs reste égale à 1,000000000000 à chaque itération.
 
### Taille des deux graphes
 
| | 2008 | 2018 | Facteur |
|---|--:|--:|--:|
| Pages | 3 676 126 | 13 685 337 | × 3,7 |
| Liens | 50 270 571 | 163 380 007 | × 3,3 |
| Degré sortant de Nantes | 162 | 585 | × 3,6 |
| Masse de Nantes dans le PPR | 16,96 % | 15,22 % | |
 
Temps sur 2 workers `n2-highmem-4` (même configuration qu'en 2018, 20 itérations) :
 
| Algorithme | Préparation (s) | 20 itérations (s) | Par tour (s) | Par tour en 2018 (s) |
|---|--:|--:|--:|--:|
| PR | 45,89 | 262,92 | 13,15 | 39,73 |
| PPR | 42,37 | 230,53 | 11,53 | 42,98 |
 
Le temps par tour est environ 3 à 4 fois plus court, pour un graphe environ 3,3 fois plus petit en liens : le coût suit à peu près le nombre de liens.
 
### Le centre de Wikipédia : top 20 du PageRank
 
| Rang 2018 | Page | Rang 2008 |
|--:|---|--:|
| 1 | United States | 1 |
| 2 | World War II | 10 |
| 3 | United Kingdom | 2 |
| 4 | Germany | 4 |
| 5 | The New York Times | > 20 |
| 6 | Association football | > 20 |
| 7 | List of sovereign states | > 20 |
| 8 | Race and ethnicity in the United States Census | 7 |
| 9 | India | 15 |
| 10 | Canada | 8 |
| 11 | New York City | > 20 |
| 12 | Animal | > 20 |
| 13 | Catholic Church | > 20 |
| 14 | China | > 20 |
| 15 | Australia | 11 |
| 16 | Italy | 16 |
| 17 | London | 18 |
| 18 | Japan | 13 |
| 19 | Russia | > 20 |
| 20 | England | 6 |
 
Pages du top 20 de 2008 absentes du top 20 de 2018 : **2007** (3e), **2006** (5e), **2005** (9e), **2004** (12e), *English language* (14e), **2003** (17e), *Spain* (19e), **2001** (20e).
 
**Commentaire.**
 
* **Un noyau stable.** 12 pages sur 20 sont communes aux deux tops. *United States* est première dans les deux cas, *Germany* quatrième dans les deux cas, *Italy* seizième dans les deux cas. Les grands pays (Royaume-Uni, Canada, Australie, Inde, Japon, Angleterre) restent au sommet.
* **Les pages d'années disparaissent.** Six pages d'années (2001, 2003 à 2007) sont dans le top 20 de 2008 et aucune en 2018. Nous n'avons pas vérifié la cause ; une hypothèse plausible est la fin du lien automatique des dates dans les articles.
* **De nouvelles entités transversales apparaissent** en 2018 : *The New York Times*, *Association football*, *List of sovereign states*, *Animal*, *Catholic Church*, *China*, *Russia*, *New York City*. Ce sont des pages vers lesquelles pointent beaucoup d'articles et de modèles.
* **Mouvements notables :** *World War II* passe de la 10e à la 2e place ; *England* tombe de la 6e à la 20e.
* **Valeurs :** les valeurs brutes ne sont pas comparables (N diffère). À titre d'ordre de grandeur, PR × N vaut environ 12 900 pour *United States* en 2008 et environ 19 400 en 2018.
 
### Le voisinage de Nantes : top 20 du PPR
 
| Rang 2018 | Page | Rang 2008 |
|--:|---|--:|
| 1 | Nantes | 1 |
| 2 | Departments of France | 2 |
| 3 | Communes of France | 3 |
| 4 | Paris | 9 |
| 5 | World War II | > 20 |
| 6 | Loire-Atlantique | 8 |
| 7 | Loire | > 20 |
| 8 | United States | 4 |
| 9 | Brittany | 14 |
| 10 | Pays de la Loire | 20 |
| 11 | Germany | 5 |
| 12 | United Kingdom | > 20 |
| 13 | Communes of the Loire-Atlantique department | > 20 |
| 14 | Prefectures in France | > 20 |
| 15 | Italy | > 20 |
| 16 | Marseille | > 20 |
| 17 | Latin | 17 |
| 18 | Nantes Metropolis | > 20 |
| 19 | French Revolution | > 20 |
| 20 | Spain | > 20 |
 
Pages du top 20 de 2008 absentes du top 20 de 2018 : *England* (7e), **2007** (6e), **2006** (10e), *Nantes Cathedral* (11e), *Château des ducs de Bretagne* (12e), *Claude Cahun* (13e), **2005** (15e), *French language* (16e), *London* (18e), **2004** (19e).
 
**Commentaire.**
 
* **Un noyau stable.** 10 pages sur 20 sont communes. Le haut du classement reste le même : *Nantes*, *Departments of France*, *Communes of France* occupent les rangs 1 à 3 dans les deux années. On retrouve aussi *Paris*, *Loire-Atlantique*, *Brittany*, *Pays de la Loire* et les hubs mondiaux *United States*, *Germany* et *Latin*.
* **Ce qui change.** En 2008, trois pages très locales sont dans le top 20 (*Nantes Cathedral*, *Château des ducs de Bretagne*, *Claude Cahun*). En 2018, elles laissent la place à des pages plus structurelles (*Communes of the Loire-Atlantique department*, *Prefectures in France*, *Nantes Metropolis*) et à des hubs généraux (*World War II*, *United Kingdom*, *Italy*, *Spain*, *Marseille*, *French Revolution*). Les pages d'années (2004 à 2007) sont aussi dans le top 20 du PPR de 2008, comme dans le PR.
* **Le degré sortant de Nantes a été multiplié par 3,6** (162 en 2008, 585 en 2018) : la masse que Nantes redistribue est donc répartie sur beaucoup plus de pages. Vérification : une page liée uniquement par Nantes reçoit $0{,}85 \times 0{,}1696 / 162 \approx 8{,}90 \times 10^{-4}$ en 2008, ce qui est exactement la valeur observée ($8{,}897 \times 10^{-4}$), contre $2{,}21 \times 10^{-4}$ en 2018.
 
### Rapport PPR / PR en 2008
 
Le tableau ci-dessous est celui produit par `analyser_resultats.py` (PPR ≥ 1/N = 2,720e-7), **sans plancher sur le PR**. Il n'est donc comparable qu'au classement « sans plancher » de 2018 (voir *Diagnostic du classement sans plancher de PR*), pas au top 20 final de 2018.
 
| # | Page | ID | PR | PPR | PPR/PR |
|--:|---|--:|--:|--:|--:|
| 1 | Nantes | 67453 | 9.862e-06 | 1.696e-01 | 1.72e+04 |
| 2 | Alain Barbe-Torte | 825095 | 9.879e-08 | 8.897e-04 | 9.01e+03 |
| 3 | Passage Pommeraye | 3126238 | 9.879e-08 | 8.897e-04 | 9.01e+03 |
| 4 | Castle of the Dukes of Brittany | 12482226 | 9.879e-08 | 8.897e-04 | 9.01e+03 |
| 5 | Nantes cathedral | 13181544 | 9.879e-08 | 8.897e-04 | 9.01e+03 |
| 6 | Théâtre Graslin | 14961741 | 1.003e-07 | 8.902e-04 | 8.87e+03 |
| 7 | Université de Nantes | 8868064 | 1.015e-07 | 8.897e-04 | 8.77e+03 |
| 8 | Chronicle of Nantes | 13671752 | 1.015e-07 | 8.897e-04 | 8.77e+03 |
| 9 | Notre-Dame-des-Landes | 15810209 | 1.116e-07 | 8.912e-04 | 7.99e+03 |
| 10 | Machines of the Isle of Nantes | 12058779 | 1.142e-07 | 8.897e-04 | 7.79e+03 |
 
* Les quatre premières pages ont exactement le même PR (9,879e-8) et le même PPR (8,897e-4), égal à la valeur calculée plus haut pour une page liée uniquement par Nantes. C'est le même artefact qu'en 2018 : ces pages ont très probablement un seul lien entrant, venu de Nantes. Nous n'avons pas vérifié leur degré entrant en 2008.
* Leur PR est inférieur à 1/N = 2,720e-7 : un plancher PR ≥ 1/N, comme en 2018, les écarterait. Nous n'avons pas calculé ce classement pour 2008 ; il ne se lit donc pas encore comme celui de 2018.
* Même sans plancher, le haut du classement ne contient que des pages liées à Nantes (*Passage Pommeraye*, *Théâtre Graslin*, *Université de Nantes*, *Machines of the Isle of Nantes*, *Notre-Dame-des-Landes*), comme en 2018.
 
### Conclusion
 
* **Le centre de Wikipédia a peu changé en haut, mais sa composition a changé.** Les grands pays (*United States*, *United Kingdom*, *Germany*, *Italy*, *Canada*…) restent au sommet (12 pages communes sur 20). Les pages d'années, très centrales en 2008, disparaissent du top 20 ; des pages transversales (*The New York Times*, *Association football*, *List of sovereign states*…) apparaissent.
* **Le voisinage de Nantes est stable à moitié** (10 pages communes sur 20). Le noyau administratif et géographique reste le même (*Departments of France*, *Communes of France*, *Paris*, *Loire-Atlantique*, *Brittany*, *Pays de la Loire*). Le reste est renouvelé : des pages très locales en 2008, des pages structurelles et des hubs généraux en 2018.
* **Limites.** Le graphe de 2008 est environ 3,7 fois plus petit en pages : une page « absente du top 20 de 2008 » n'est pas forcément mal classée, elle n'existait peut-être pas. Nous avons comparé les 20 premières positions, sans corrélation de rangs sur l'ensemble des pages.
 
### Reproduire
 
```
gsutil cp enwiki.wikilink_graph.2008-03-01.csv.gz $BUCKET/raw/2008/
creer_cluster pr-2008 2
gcloud dataproc jobs submit pyspark src/prepare_graphe.py \
  --cluster=pr-2008 --region=$REGION -- \
  --input-glob "$BUCKET/raw/2008/*.csv.gz" --output $BUCKET/parquet_2008 --partitions 96
for MODE in pr ppr; do
  gcloud dataproc jobs submit pyspark src/pagerank_wikipedia.py \
    --cluster=pr-2008 --region=$REGION -- \
    --mode $MODE --iterations 20 --partitions 96 \
    --input $BUCKET/parquet_2008 --output $BUCKET/out/${MODE}_2008 \
    2>&1 | tee resultats/${MODE}_2008.log
done
gcloud dataproc jobs submit pyspark src/analyser_resultats.py \
  --cluster=pr-2008 --region=$REGION -- \
  --pr $BUCKET/out/pr_2008 --ppr $BUCKET/out/ppr_2008 \
  --titres $BUCKET/parquet_2008/titres 2>&1 | tee resultats/classements_2008.log
gcloud dataproc clusters delete pr-2008 --region=$REGION --quiet
```

## Organisation du dépôt

```
src/
  pagerank_wikipedia.py    # Calcul PR et PPR : --mode, --iterations, --partitions, --show-plan, --input, --output, --aqe
  prepare_graphe.py        # Conversion TSV/CSV.GZ -> Parquet (liens, pages, degres, titres) avec repartition(96)
  analyser_resultats.py    # Extraction des Top 20 PR, PPR, PPR/PR et étude de sensibilité du seuil
  diagnostic_ratio.py      # Diagnostic du PPR/PR : degré entrant, titres jumeaux, plancher de PR
  verifier_wikipedia10.py  # Vérification des schémas et présence de Nantes
resultats/
  pr_2n.log, pr_4n.log, pr_6n.log       # Logs complets et plans physiques PR (2, 4, 6 workers)
  ppr_2n.log, ppr_4n.log, ppr_6n.log    # Logs complets et plans physiques PPR (2, 4, 6 workers)
  classements_2018.log                  # Sortie brute des classements Top 20 et étude du seuil
  classements_2008.log                  # Sortie brute des classements Top 20 et étude du seuil
  pr_2008.log, ppr_2008.log             # Logs complets et plans physiques PR et PPR pour le dataset de 2008
  diagnostic_ratio.log                  # Diagnostic du classement PPR/PR et classements avec plancher de PR
  pr_2n_3it_noaqe.log, pr_2n_3it_aqe.log # Test AQE : 3 itérations PR sur 2 workers, sans puis avec AQE
docs/img/                  # Captures de la Spark UI (exécuteurs, SQL, stages) du test de 3 itérations
scripts/                   # creer_echantillon_10pct.sh, fragmenter_complet.sh, benchmark.sh
tests/                     # test_networkx.py, test_formule_python.py
exemples/                  # Graphe jouet de 6 pages
experiences/               # Tests unitaires de shuffle (test_pr_shuffle.py, test_ppr_shuffle.py)

```

## Reproduire sur Google Cloud Dataproc

```
export REGION="europe-west9"
export BUCKET="gs://pagerank-2026-data"
export IMAGE="2.2.90-debian12"   # image relevée sur le cluster d'analyse (Spark 3.5.3)

# Création d'un cluster : $1 = nom, $2 = nombre de workers (n2-highmem-4)
creer_cluster() {
  gcloud dataproc clusters create "$1" \
    --region=$REGION --num-workers="$2" --image-version=$IMAGE \
    --master-machine-type=n2-standard-4 --worker-machine-type=n2-highmem-4 \
    --master-boot-disk-size=100GB --worker-boot-disk-size=200GB \
    --max-idle=20m --enable-component-gateway \
    --properties="spark:spark.dynamicAllocation.enabled=false,spark:spark.executor.instances=$((2*$2)),spark:spark.executor.cores=2,spark:spark.executor.memory=10g,spark:spark.executor.memoryOverhead=2g,spark:spark.driver.memory=6g"
}

# 1. Conversion de l'archive brute en Parquet (96 partitions), sur 2 workers
creer_cluster pr-test 2
gcloud dataproc jobs submit pyspark src/prepare_graphe.py \
  --cluster=pr-test --region=$REGION -- \
  --input-glob "$BUCKET/raw/2018/*.csv.gz" --output $BUCKET/parquet_full --partitions 96
gcloud dataproc clusters delete pr-test --region=$REGION --quiet

# 2. Benchmarks sur N in {2, 4, 6} workers
mkdir -p resultats
for N in 2 4 6; do
  creer_cluster pr-$N $N
  for MODE in pr ppr; do
    gcloud dataproc jobs submit pyspark src/pagerank_wikipedia.py \
      --cluster=pr-$N --region=$REGION -- \
      --mode $MODE --iterations 20 --partitions 96 --show-plan \
      --input $BUCKET/parquet_full --output $BUCKET/out/${MODE}_${N}n \
      2>&1 | tee resultats/${MODE}_${N}n.log
  done
  gcloud dataproc clusters delete pr-$N --region=$REGION --quiet
done

# 3. Classements, diagnostic du PPR/PR et test AQE (cluster de 2 workers)
creer_cluster pr-analyse 2

gcloud dataproc jobs submit pyspark src/analyser_resultats.py \
  --cluster=pr-analyse --region=$REGION -- \
  --pr $BUCKET/out/pr_6n --ppr $BUCKET/out/ppr_6n \
  --titres $BUCKET/parquet_full/titres \
  2>&1 | tee resultats/classements_2018.log

gcloud dataproc jobs submit pyspark src/diagnostic_ratio.py \
  --cluster=pr-analyse --region=$REGION -- \
  --pr $BUCKET/out/pr_6n --ppr $BUCKET/out/ppr_6n \
  --titres $BUCKET/parquet_full/titres --liens $BUCKET/parquet_full/liens \
  2>&1 | tee resultats/diagnostic_ratio.log

gcloud dataproc jobs submit pyspark src/pagerank_wikipedia.py \
  --cluster=pr-analyse --region=$REGION -- \
  --mode pr --iterations 3 --partitions 96 --show-plan \
  --input $BUCKET/parquet_full --output $BUCKET/out_test/pr_noaqe \
  2>&1 | tee resultats/pr_2n_3it_noaqe.log

gcloud dataproc jobs submit pyspark src/pagerank_wikipedia.py \
  --cluster=pr-analyse --region=$REGION -- \
  --mode pr --iterations 3 --partitions 96 --show-plan --aqe \
  --input $BUCKET/parquet_full --output $BUCKET/out_test/pr_aqe \
  2>&1 | tee resultats/pr_2n_3it_aqe.log

gcloud dataproc clusters delete pr-analyse --region=$REGION --quiet
```

Les clusters de la conversion et des benchmarks ont été créés sans fixer l'image, avec l'image Dataproc par défaut de l'époque (Spark 3.5.3) ; `--image-version` permet de reproduire l'environnement à l'identique.

## Limites et remarques méthodologiques

* **Captures d'écran Spark UI :** elles portent sur le test de 3 itérations sur 2 workers, pas sur les benchmarks de 2, 4 et 6 nœuds, et ne montrent que la jointure de mise à jour, les stages et les exécuteurs. La preuve du shuffle unique de l'agrégation par destination repose sur les plans texte des logs (`--show-plan`). Le nombre d'exécuteurs a été relevé dans la Spark UI pour 2 workers (4 exécuteurs) ; pour 4 et 6 workers, 8 et 12 exécuteurs ont été demandés mais non relevés.

* **Bonus 2008 :** la comparaison temporelle avec l'instantané Wikipédia de 2008 n'a pas été réalisée afin de préserver le crédit étudiant GCP après les six exécutions complètes sur 2018.

* **Répétabilité :** chaque configuration $(N, \text{mode})$ a été mesurée une seule fois sur 20 itérations ($\pm 15\,\%$ de variation naturelle d'un tour à l'autre). Le test de l'AQE porte sur 3 itérations, un seul cluster de 2 workers et une seule exécution par mode.

* **Choix des seuils :** le seuil $\text{PPR} \ge 1/N$ (comparaison au surfeur uniforme) et le plancher $\text{PR} \ge 1/N$ sont des conventions. Le plancher détermine le haut du classement PPR/PR (le top 20 est identique pour $\text{PPR} \ge 1/N$ et $\text{PPR} \ge 10/N$) ; un plancher plus haut donnerait un autre top 20, que nous n'avons pas calculé.

* **Qualité du graphe :** l'instantané contient des nœuds qui sont des variantes de titre (casse, accents) de pages existantes, avec un seul lien entrant (exemples : *Ile de Nantes*, *Chateau des Ducs de Bretagne*). Les redirections ne sont donc pas toutes résolues. PR et PPR sont calculés sur le graphe tel que fourni ; ces nœuds ne sont écartés que dans le classement PPR/PR, par le plancher de PR.

* **Versions :** `requirements.txt` fixe `pyspark==4.3.0` pour l'exécution locale ; les benchmarks et analyses sur Dataproc ont tourné sur Spark 3.5.3.

## Références

Brin & Page (1998) ; Page, Brin, Motwani & Winograd (1999) ; Haveliwala (2002) ; Gleich (2015) ; Zaharia et al., *Resilient Distributed Datasets* (NSDI 2012) ; Armbrust et al., *Spark SQL* (SIGMOD 2015) ; Consonni, Laniado & Montresor, *WikiLinkGraphs* (ICWSM 2019, `doi:10.5281/zenodo.2539424`).
