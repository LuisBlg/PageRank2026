# Résultats expérimentaux obtenus (état au 18 novembre 2026)

Ce document regroupe les résultats **effectivement observés** dans les sorties du projet. Les logs bruts restent dans le dossier local `resultats/` (ignoré par Git) et ont été fournis pour relecture. Ne pas extrapoler ces chiffres au graphe Wikipédia complet.

## 1. Graphe jouet (6 pages)

Graphe dirigé utilisé dans `exemples/pagerank.py` et `exemples/ppr.py` : Nantes, France, Loire, Rennes, Angers, Bretagne ; 7 liens.

La vérification `tests/test_networkx.py` utilise `networkx.pagerank` avec `alpha=0.85`, `tol=1e-12` et jusqu'à 1 000 itérations. Cette référence vise la convergence, tandis que les scripts Spark effectuent **20 itérations fixes** : les résultats ne sont pas nécessairement *exactement* égaux au dernier chiffre.

| Page | PR Spark après 20 itérations | PPR Spark (Nantes) après 20 itérations |
|---|---:|---:|
| Nantes | ~0,319201774 | ~0,478277780 |
| Loire | ~0,323704117 | ~0,250697400 |
| France | ~0,134493761 | ~0,135512410 |
| Rennes | ~0,134493761 | ~0,135512410 |
| Angers | ~0,044053294 | 0 |
| Bretagne | ~0,044053294 | 0 |

Ces valeurs proviennent des sorties précédentes de l'expérience sur le graphe jouet ; elles peuvent être reproduites avec les exemples, mais ne sont **pas** des résultats Wikipédia.

## 2. Wikipédia : prétraitement sur 10 % des liens

Source : Wikipédia en anglais, WikiLinkGraphs, instantané du 1er mars 2018 ; échantillonnage aléatoire de **10 % des lignes** du TSV brut, divisé en fichiers de 500 000 lignes pour lecture en parallèle.

| Indicateur | Valeur obtenue |
|---|---:|
| Liens dans le Parquet | **16 344 757** |
| Pages distinctes (sources ∪ destinations) | **6 174 257** |
| Pages avec au moins un lien sortant | **4 886 851** |
| Pages sans lien sortant dans ce sous-graphe (différence) | **1 287 406** |
| Présence de Nantes, identifiant `67453` | Oui |
| Liens sortants de Nantes dans l'échantillon | **62** |
| Liens entrants vers Nantes dans l'échantillon | **273** |

Fichiers Parquet produits : `data/wiki/parquet10/liens/`, `/pages/`, `/degres/`.

## 3. Extraction expérimentale de 20 000 liens

**Graphe analysé :** 20 000 liens, 22 943 pages (sous-extrait du Parquet 10 % avec `.limit(20000)`). Ce n'est pas l'échantillon complet de 10 %.

### PageRank classique : 20 itérations

Somme des rangs `1.000000000000` à la précision d'affichage de chaque itération. Les versions avant/après agrégation commune aboutissent aux mêmes scores (valeurs ci-dessous), selon les logs `test_iterations_20.log` et `test_pr_shuffle_20.log`.

| ID de page | Rang final |
|---|---:|
| 3463 | 0,00420116986518387 |
| 525730 | 0,0039073545165159785 |
| 53509 | 0,0038872001272233126 |
| 922843 | 0,0033139677143008564 |
| 28222445 | 0,0027242607006057744 |

Masse des pages sans lien sortant au début de l'itération 20 : `0.7378171667808836`.

### PPR : 20 itérations

Dans **ce test uniquement**, la page de départ choisie automatiquement est **28343615**, **et non Nantes**. Cette page possède 3 liens sortants dans le graphe réduit. Somme des rangs `1.000000000000` à chaque tour (précision d'affichage). Les versions avant/après agrégation commune ont les mêmes valeurs finales :

| ID de page | PPR final |
|---|---:|
| 28343615 | 0,5583489737415337 |
| 126630 | 0,14721700875282212 |
| 3607937 | 0,14721700875282212 |
| 276104 | 0,14721700875282212 |

Masse des pages sans sortie au début de l'itération 20 : `0.4804105573429807`.

### Vérification des plans

Sur les expériences de 20 000 liens, les plans `explain()` des itérations 1, 2, 20 affichent un `Exchange hashpartitioning(source, 8)` sur l'agrégation commune, et **pas de nouvel `Exchange` au niveau des deux jointures principales**. D'autres `Exchange` sont visibles dans les sous-plans de caches préparés antérieurement. Ces observations ne prouvent **pas** à elles seules qu'il y a exactement un shuffle exécuté par itération en comptant tous les jobs auxiliaires.

## 4. Premier essai sur 16 344 757 liens

Un essai du programme commun `src/pagerank_wikipedia.py` a été lancé en local en mode PPR (`--mode ppr --iterations 1 --partitions 32 --show-plan`). Le log `resultats/ppr_wikipedia10_test.log` indique :

```text
Algorithme : ppr
Iterations : 1
Partitions : 32
Nombre de pages : 6174257
Nombre de liens : 16344757
Preparation : 62.96 s
=== ITERATION 1 ===
=== PLAN AGREGATION ===
HashAggregate
  Exchange hashpartitioning(source, 32)
    HashAggregate
      Union
        contributions depuis les liens
        contributions des pages sans sortie
```

**Le log s'arrête avant la fin de cette première itération.** Il ne contient ni la masse sans sortie finale, ni la somme des rangs, ni le classement. Le poste utilisateur aurait subi un plantage : la cause n'est pas démontrée par les logs (pression mémoire, disque ou autre). **Il n'existe pas de résultat PR/PPR calculé pour les 16,3 millions de liens dans ce dépôt.**

## 5. Ce qui manque encore

Aucune mesure exploitable de performance 2/4/6 nœuds ; pas de classement final des 20 premières pages de Wikipédia ; pas de rapport PPR/PR sur ce grand graphe ; pas de preuve Spark UI du nombre exact de shuffles par itération.

## 6. Mise à jour du 20 novembre 2026 : 20 itérations sur 16,3 M de liens

Cette section remplace les sections 4 et 5 : le calcul sur l'échantillon de 10 % (16 344 757 liens, 6 174 257 pages) est désormais terminé, en `local[2]` (Spark 4.3.0, Java 25, Python 3.14.4).

| Mode | Préparation | 20 itérations | Par tour | Somme finale |
|---|--:|--:|--:|--:|
| PR | 31,24 s | 351,70 s | 17,58 s | 0,999999999999 |
| PPR (Nantes) | 32,42 s | 349,39 s | 17,47 s | 1,000000000000 |

Classements détaillés et commentaires : voir le README. Toujours non réalisés : benchmark 2/4/6 nœuds, graphe complet, bonus 2008.