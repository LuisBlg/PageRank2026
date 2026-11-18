# Passation technique — ce qui reste à faire

**À lire en premier par la personne qui reprend le projet.** Mise à jour : 18 novembre 2026.

## Situation en une minute

Nous avons implémenté **PR** et **PPR** manuellement en **PySpark DataFrame** (pas de GraphFrames ni d'opérations RDD dans le code). Les versions optimisées ont été testées avec succès pendant **20 itérations sur 20 000 liens**. Le graphe Wikipédia 2018 échantillonné à 10 % des liens a été prétraité en Parquet (**16 344 757 liens**, **6 174 257 pages**) et Nantes a été confirmé dans les données (**ID 67453**, 62 sortants / 273 entrants). Le programme commun `src/pagerank_wikipedia.py` réussit sa préparation en ~63 s dans un essai local, mais **la première itération du grand graphe ne se termine pas sur le PC utilisé**. Il faut poursuivre sur des ressources adaptées et ne pas conclure trop vite à un bug logiciel.

**Fichiers à connaître** :

| Fichier | Rôle | Fiabilité actuelle |
|---|---|---|
| `src/pagerank_wikipedia.py` | Programme commun (`--mode pr` / `--mode ppr`) sur Parquet 10 % | **Prototype à valider à grande échelle** |
| `src/prepare_graphe.py` | Transforme les fragments TSV 10 % en Parquet | **Exécuté avec succès** |
| `src/verifier_wikipedia10.py` | Vérifie la présence et les liens Nantes | **Exécuté avec succès** |
| `experiences/test_pr_shuffle.py` | PR optimisé, 20 itérations sur 20 000 liens | **Validé localement** |
| `experiences/test_ppr_shuffle.py` | PPR optimisé, départ 28343615, sur 20 000 liens | **Validé localement** |
| `exemples/compare_rangs.py` | Classements et ratio du **graphe jouet** seulement | **Ne pas utiliser tel quel pour les résultats Wikipédia** |
| `docs/RESULTATS.md` | Chiffres exacts et limites des preuves | **Référence de passation** |

## Priorités de reprise

1. **Environnement de calcul** — Obtenir un cluster Spark / machine avec RAM et disque suffisants, placer le Parquet sur le stockage accessible à tous les exécuteurs (HDFS, stockage partagé ou autre stratégie adaptée). Un chemin relatif `data/wiki/parquet10` sur le disque du driver **n'est pas nécessairement visible par les workers**. Éviter de relancer sur le portable ayant planté.
2. **Valider une itération sur les 10 %** — Démarrer avec `--mode ppr --iterations 1`, contrôler la masse sans sortie, `sum(rang)`, les shuffles et l'état de la Spark UI. La préparation a déjà été validée localement, la boucle non. Répéter pour `pr`.
3. **Finaliser l'architecture du programme** — Rendre le chemin d'entrée (`DOSSIER`) et de sortie configurables, rendre la configuration Spark compatible cluster (masters/mémoires), ajouter sauvegarde Parquet des scores finaux (actuellement `show(10)` seulement). Ne pas modifier la formule de PR/PPR sans tests de non-régression.
4. **Gérer les gros volumes** — Examiner le coût des deux `localCheckpoint(eager=True)` par itération, la conservation du partitionnement après checkpoint, la pression RAM/disque, les coûts de jointure, et le `unpersist()`. Éviter les analyses lourdes inutiles à chaque tour ; faire les sommes de contrôle en mode diagnostic puis chronométrer un mode benchmark sans ces contrôles (ne pas sacrifier la vérification finale).
5. **Prouver l'optimisation shuffle** — La stratégie actuelle crée une destination fictive `-1` pour les pages sans sortie, puis regroupe ses rangs et les contributions ordinaires par un unique `groupBy`. Sur les 20 000 liens, le plan de l'agrégation montre un `Exchange` ; **il faut encore prouver le nombre total de shuffles réellement exécutés par itération**, y compris les jobs annexes, avec Spark UI. Comparer AQE activé/désactivé et vérifier les plans physiques réels. L'exigence « un Exchange par itération » n'est **pas encore démontrée globalement**.
6. **Exécuter 20 itérations** — D'abord sur 10 %, puis sur Wikipédia complet (prétraitement à adapter ; pas de préparation du complet dans le dépôt). Vérifier la somme finale et les rangs finaux PR/PPR.
7. **Produire les résultats scientifiques** — Top 20 PR, top 20 PPR **depuis Nantes (67453)**, classement des 20 ratios `PPR/PR` après filtrage d'un **PPR trop faible**, avec seuil choisi et **justifié** sur les résultats réels. `exemples/compare_rangs.py` n'est qu'une démonstration : `SEUIL_PPR=1e-12` est provisoire, pas une justification. Prévoir le rapprochement ID de page ↔ titre (les Parquets préparés n'enregistrent pas les titres).
8. **Benchmarks demandés** — 2, 4 et 6 nœuds, configuration par nœud homogène (CPU/RAM), respecter la limite de **32 vCPU au total**. Comparer PR et PPR, séparer chronométrage préparation vs itérations, rapporter la configuration Spark et les variations observées. Éviter les benchmarks locaux actuels comme résultat final.
9. **Rendu** — Compléter le README avec classements, graphiques, temps, méthode d'optimisation, plans d'exécution/Spark UI et résultats ; bonus éventuel : Wikipédia 2008 si le reste est terminé.

## Points techniques importants

### Les graphes disponibles ne sont pas les mêmes

- `exemples/` : **graphe jouet de 6 sommets**, seulement pour la formule et la comparaison NetworkX.
- `experiences/` : **20 000 liens** issus d'un `.limit(20000)` sur les données Parquet ; page de départ PPR = **28343615**, **pas Nantes**.
- `data/wiki/parquet10/` : **16 344 757 liens**, **6 174 257 pages** ; Nantes (67453) est la bonne source du PPR sur cet échantillon.
- Wikipédia **complet** : le brut compressé existe sur Zenodo, mais le pipeline complet et les calculs à l'échelle du sujet ne sont pas réalisés ici.

### Optimisation actuelle

Les liens `source → destination` sont enrichis une fois avec le degré sortant (`liens_prepares`), puis repartitionnés par `source` ; les rangs sont également identifiés par `source`. Chaque tour fait les contributions depuis les liens et ajoute les rangs des pages sans sortie à une destination artificielle `-1`, puis `groupBy("source")`. Cette agrégation matérialisée (`localCheckpoint`) fournit à la fois les contributions vers les pages et la masse `D` (ligne `-1`). On applique ensuite `r'(p)=(1-d)*v(p)+d*(recu(p)+v(p)*D)` et on checkpoint les nouveaux rangs.

Les plans affichent, dans les expériences locales, un `Exchange` au regroupement des contributions et pas de repartitionnement supplémentaire autour des jointures principales. Les `Exchange` présents **dans les plans des caches** correspondent à leur construction initiale ; ils ne doivent pas être confondus avec des shuffles répétés. Toutefois un `explain()` statique **ne garantit pas** le coût réel des jobs ni les optimisations avec AQE.

### Risques identifiés dans le code actuel

- `src/pagerank_wikipedia.py` fixe `DOSSIER="data/wiki/parquet10"` et `NANTES=67453` ; pas d'option de chemin complet ni d'export des rangs.
- `SparkSession.builder` n'impose pas de master : il dépend de `spark-submit` / de l'environnement. `--partitions` règle la valeur Spark de shuffle, **pas** le nombre de CPU.
- Les données préparées sont en cache `MEMORY_AND_DISK`, et deux checkpoints locaux par tour consomment du stockage. Le `localCheckpoint` **n'est pas tolérant aux pertes d'exécuteurs**.
- Les calculs `N`, `count(liens)`, `sum(rang)` à chaque itération, extraction de la ligne fictive, les checkpoints et l'affichage final doivent être répartis correctement entre temps de préparation, temps d'itération et diagnostic.
- La comparaison PR/PPR et les titres de pages ne sont pas intégrés au pipeline final.
- Les scripts `tests/test_networkx.py` sont des **scripts autonomes**, pas une suite de tests automatisés avec assertions exactes.
- Le mécanisme de stockage et de coupure de lignée doit être vérifié après passage en mode distribué (et avec AQE).

## Reproduction après clonage (sur machine adaptée)

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt

# Placer le .csv.gz de WikiLinkGraphs 2018 dans data/wiki/
bash scripts/creer_echantillon_10pct.sh
python src/prepare_graphe.py
python src/verifier_wikipedia10.py

# Lancement pilote sur machine/cluster avec ressources adaptées
spark-submit --master 'local[2]' --driver-memory 4g   src/pagerank_wikipedia.py --mode ppr --iterations 1 --partitions 32 --show-plan
```

La dernière commande représente **une tentative d'exécution locale**, pas une configuration recommandée pour le benchmark final ; elle a été interrompue par un plantage sur le poste du développeur. Sur un vrai cluster, adapter le déploiement Spark et la distribution des données. Le dossier `data/` n'est pas versionné.

## Critères avant de déclarer le projet terminé

Il faudra prouver la bonne valeur des rangs (sommes et classements), la correction PR/PPR Nantes, la reproductibilité, le respect de l'implémentation PySpark DataFrame, la preuve réelle des shuffles, les chronométrages corrects du prétraitement et de 20 itérations, et les comparaisons 2/4/6 nœuds. Ce travail **reste à faire** : le dépôt actuel est une base de reprise, pas la livraison finale.
