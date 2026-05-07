# Guide de Démonstration — Validation devant la Professeure

> Ce document explique **pas à pas** comment lancer le projet, ce que vous devez voir à chaque étape, et ce qu'il faut savoir expliquer. Lisez-le entièrement avant la soutenance.

---

## Avant de commencer — Vérifications préalables

```bash
# Sur votre machine locale, vérifier que Docker est installé et démarré
docker --version
docker-compose --version

# Vérifier que le CSV est bien là
ls -lh data/
# Vous devez voir : Chicago_Energy_Benchmarking_20260507.csv (~5-6 Mo)
```

Si Docker n'est pas démarré : ouvrez Docker Desktop (Windows/Mac) ou lancez `sudo systemctl start docker` (Linux).

---

## ÉTAPE 0 — Démarrer le cluster

### Commande

```bash
# Depuis le dossier racine du projet
docker-compose up -d
```

### Ce que vous devez voir

```
[+] Running 3/3
 ✔ Container hadoop-master   Started
 ✔ Container hadoop-worker1  Started
 ✔ Container hadoop-worker2  Started
```

### Vérification

```bash
docker-compose ps
```

Les 3 conteneurs doivent être en état **Up** (pas Exit, pas Restarting).

### Ce qu'il faut expliquer à la prof

> *"Notre cluster est simulé avec Docker. On a 1 machine maître (hadoop-master) qui gère les métadonnées HDFS via le NameNode et les ressources CPU/RAM via le ResourceManager YARN. Les 2 workers stockent les blocs de données via leurs DataNodes et exécutent les calculs via leurs NodeManagers."*

---

## ÉTAPE 1 — Démarrer les services Hadoop et charger le CSV

### Commandes

```bash
# Entrer dans le conteneur master
docker exec -it hadoop-master bash

# Démarrer HDFS
start-dfs.sh

# Démarrer YARN
start-yarn.sh

# Démarrer HBase
start-hbase.sh
```

### Ce que vous devez voir après `start-dfs.sh`

```
Starting namenodes on [hadoop-master]
Starting datanodes
Starting secondary namenodes [hadoop-master]
```

### Ce que vous devez voir après `jps`

```bash
jps
```

```
XXXX NameNode
XXXX SecondaryNameNode
XXXX ResourceManager
XXXX HMaster         ← après start-hbase.sh
XXXX HRegionServer   ← après start-hbase.sh
XXXX Jps
```

**Si NameNode ou ResourceManager manque** : les services n'ont pas démarré. Relancez la commande correspondante.

### Interfaces Web à montrer à la prof

Ouvrez ces URLs dans un navigateur sur votre machine locale :

| URL | Ce qu'on voit | Ce qu'il faut dire |
|-----|--------------|-------------------|
| http://localhost:9870 | Interface HDFS | Cliquer sur "Datanodes" → voir 2 nœuds "In Service" |
| http://localhost:8088 | Interface YARN | Cliquer sur "Nodes" → voir 2 nœuds actifs |
| http://localhost:16010 | Interface HBase | Voir le HMaster et les RegionServers |

### Charger le CSV dans HDFS

**Depuis votre machine locale** (pas dans le conteneur) :

```bash
docker cp data/Chicago_Energy_Benchmarking_20260507.csv \
          hadoop-master:/root/Chicago_Energy_Benchmarking.csv
```

**Depuis le conteneur hadoop-master** :

```bash
hdfs dfs -mkdir -p /user/root/energy/input

hdfs dfs -put /root/Chicago_Energy_Benchmarking.csv \
              /user/root/energy/input/

hdfs dfs -ls /user/root/energy/input/
```

### Ce que vous devez voir

```
Found 1 items
-rw-r--r--   3 root supergroup   5647832 2026-05-07 ...
             ^
             Ce "3" = le fichier est répliqué 3 fois sur les DataNodes
```

### Ce qu'il faut expliquer

> *"Le CSV est maintenant dans HDFS, notre système de fichiers distribué. Le '3' indique le facteur de réplication : chaque bloc de 128 Mo est copié sur 3 DataNodes différents. Si un worker tombe en panne, les données restent accessibles sur les 2 autres."*

---

## ÉTAPE 2 — Section 1 : Jobs MapReduce

### Copier les sources Java

**Depuis votre machine locale** :

```bash
docker cp mapreduce/ hadoop-master:/root/mapreduce/
```

### Lancer la compilation et l'exécution des 3 jobs

**Dans le conteneur hadoop-master** :

```bash
bash /root/mapreduce/compile_and_run.sh
```

Le script compile les 3 jobs, les exécute, et affiche les résultats.

> **Erreur possible** : `unmappable character for encoding ASCII` → le conteneur a une ancienne version du script. Depuis votre machine locale, recopiez-le :
> ```bash
> docker cp mapreduce/compile_and_run.sh hadoop-master:/root/mapreduce/compile_and_run.sh
> ```
> Puis relancez.

---

### Job 1 — Comptage par type de propriété et par année

**Ce que vous devez voir dans la console** :

```
[Job 1] Comptage par type de propriété et par année
        Compilation...
✓ Job 1 compilé → energy-job1.jar
        Exécution...
... (logs Hadoop avec % de progression)
✓ Job 1 terminé
        Résultats (extrait) :
2022_K-12 School              423
2022_Multifamily Housing      1205
2022_Office                   389
2023_Hotel                    78
...
```

**Pour lire tous les résultats** :

```bash
hdfs dfs -cat /user/root/energy/output_job1/part-r-00000 | sort | head -30
```

**Ce qu'il faut expliquer** :

> *"Ce job utilise le pattern Compteur. Chaque Mapper lit une ligne du CSV et émet la paire (année_type, 1). On a ajouté un Combiner — c'est un mini-Reducer qui tourne sur chaque nœud avant le transfert réseau. Il réduit le volume de données envoyées sur le réseau, ce qui accélère le job. Le Reducer final somme tous les '1' pour obtenir le compte total par (année, type)."*

**Vérifier dans YARN** : http://localhost:8088 → section "Applications" → voir le job terminé avec statut SUCCEEDED.

---

### Job 2 — Moyenne Site EUI par Community Area

**Ce que vous devez voir** :

```
[Job 2] Moyenne Site EUI par Community Area
        ...
✓ Job 2 terminé
        Résultats (top 10 par EUI décroissant) :
HERMOSA         359.10 kBtu/sq ft  (45 batiments)
PULLMAN         350.00 kBtu/sq ft  (62 batiments)
DOUGLAS         248.30 kBtu/sq ft  (331 batiments)
HYDE PARK       142.20 kBtu/sq ft  (745 batiments)
...
```

**Ce qu'il faut expliquer** :

> *"Ce job est plus intéressant techniquement. Pour calculer une moyenne en MapReduce, on ne peut pas juste diviser à la fin — le Reducer doit recevoir à la fois la somme et le compte. Chaque Mapper émet (quartier, 'valeur_EUI,1'). Le Combiner agrège les données localement avant le shuffle, en émettant (quartier, 'somme_partielle,count_partiel'). Le Reducer final fait somme_totale / count_total."*

---

### Job 3 — Top 10 des bâtiments les plus polluants

**Ce que vous devez voir** :

```
[Job 3] Top 10 bâtiments les plus polluants (GHG)
        ...
✓ Job 3 terminé
=== TOP 10 BÂTIMENTS LES PLUS POLLUANTS ===
Rang  1 |    185162 tCO2e | Digital Lakeside        | Data Center              | Annee 2022
Rang  2 |    173706 tCO2e | Digital Lakeside        | Data Center              | Annee 2021
Rang  3 |    146536 tCO2e | (sans nom)              | Hospital (General ...)    | Annee 2019
Rang  4 |    138008 tCO2e | Rush University Medical | Hospital (General ...)    | Annee 2022
...
```

**Ce qu'il faut expliquer** :

> *"Ce job utilise le pattern Top-N. La difficulté est que les données sont distribuées sur plusieurs nœuds — aucun nœud ne voit toutes les lignes. Solution : chaque Mapper garde en mémoire un TreeMap des 10 meilleurs locaux (pre-filtering). À la fin du Mapper, il envoie seulement ces 10 candidats. On impose un seul Reducer pour qu'il fasse le classement global sur tous les candidats reçus."*

**Insight à mentionner** :

> *"Le résultat est intéressant : les 2 premiers sont le même Data Center 'Digital Lakeside' sur 2 années différentes. Un seul data center émet autant que 40 000 voitures par an. Ça montre que le secteur des centres de données est un enjeu climatique majeur."*

---

## ÉTAPE 3 — Section 2 : Spark

### Copier les scripts

**Depuis votre machine locale** :

```bash
docker cp spark/ hadoop-master:/root/spark/
```

### Lancer l'analyse principale

**Dans le conteneur** :

```bash
spark-submit --master local[*] /root/spark/energy_analysis.py
```

**Durée estimée** : 1 à 3 minutes (selon les ressources de la machine).

### Ce que vous devez voir (étape par étape)

**Étape 1/6 — Chargement** :
```
[1/6] Chargement du CSV depuis HDFS...
    Lignes : 28,329  |  Colonnes : 30
```

**Étape 2/6 — Nettoyage** :
```
[2/6] Nettoyage...
    Après filtre 'Submitted' : 23,193 lignes
    Données nettoyées : ~22,800 lignes
```

**Étape 3/6 — Sauvegarde Parquet** :
```
[3/6] Sauvegarde Parquet → hdfs:///user/root/energy/parquet_clean
    Sauvegarde terminée !
```

**Étape 4/6 — Statistiques descriptives** :
```
+-------+------------------+--------------------+-----------------+
|summary|          site_eui|           ghg_total|energy_star_score|
+-------+------------------+--------------------+-----------------+
|  count|             22817|               21714|            19637|
|   mean| 95.7...|        ...         |      ...        |
|  stddev|    ...           |        ...         |      ...        |
|    min|               0.1|                 0.1|              1.0|
|    max|           14680.6|           185162.0  |            100.0|
+-------+------------------+--------------------+-----------------+
```

**Étape 5/6 — Spark SQL** : plusieurs tableaux s'affichent (EUI par type, Top quartiers, évolution temporelle, bâtiments inefficaces, répartition élec/gaz).

**Étape 6/6 — Analyses avancées** :
```
Corrélation Pearson (Year Built ↔ Site EUI) : -0.XXXX
→ Corrélation négative : les bâtiments anciens tendent à consommer plus
```

### Ce qu'il faut expliquer

> *"Spark est jusqu'à 100x plus rapide que MapReduce pour les analyses interactives, parce qu'il garde les données en mémoire RAM entre les étapes. Ici, en une seule passe, on a nettoyé le dataset, converti les colonnes numériques, filtré les outliers, sauvegardé en Parquet, et exécuté 5 requêtes SQL complexes — tout ça en moins de 3 minutes."*

**Sur le format Parquet** :

> *"On sauvegarde les données nettoyées en format Parquet plutôt qu'en CSV. Parquet est un format colonaire binaire — pour lire seulement les colonnes 'site_eui' et 'community_area', il lit uniquement ces 2 colonnes sur disque et ignore les 28 autres. C'est 5 à 10 fois plus rapide que de relire le CSV entier."*

**Sur Spark SQL** :

> *"Spark SQL permet d'écrire du SQL classique sur des DataFrames distribués. Spark traduit la requête SQL en un plan d'exécution optimisé appelé DAG, et l'exécute en parallèle sur les workers."*

### Lancer les requêtes avancées (optionnel)

```bash
spark-submit --master local[*] /root/spark/spark_sql_queries.py
```

Affiche les Window Functions (classement par type), le pivot des EUI par année, et les bâtiments ayant amélioré leur score ENERGY STAR entre 2020 et 2022.

---

## ÉTAPE 4 — Section 3 : HBase

### Copier les scripts HBase dans le conteneur

**Depuis votre machine locale** (avant toute autre commande HBase) :

```bash
docker cp hbase/ hadoop-master:/root/hbase/
```

### Créer la table

**Dans le conteneur** :

```bash
bash /root/hbase/create_table.sh
```

**Ce que vous devez voir** :

```
Table energy_benchmarking est créée
{NAME => 'info',      ...}
{NAME => 'energy',    ...}
{NAME => 'emissions', ...}
{NAME => 'location',  ...}
```

### Charger les données

```bash
pip install happybase
hbase thrift start &
sleep 5
python3 /root/hbase/load_data.py
```

**Ce que vous devez voir** :

```
Connexion à HBase (Thrift)...
  Connexion réussie !
  Table 'energy_benchmarking' existe déjà.

Chargement de /root/Chicago_Energy_Benchmarking.csv...
  1,000 lignes (850 lignes/sec)...
  2,000 lignes (870 lignes/sec)...
  ...

Chargement terminé !
  Lignes insérées : 23,193
  Lignes sautées  : 5,136 (Not Submitted)
  Durée           : ~27s
```

### Requêtes HBase à montrer à la prof

```bash
hbase shell
```

**Requête 1 — Accès direct à une ligne (< 5ms)** :
```
get 'energy_benchmarking', '2022_101722'
```
Attendu : affichage de toutes les colonnes du bâtiment ID 101722 en 2022.

**Requête 2 — Scan par année** :
```
scan 'energy_benchmarking', {STARTROW => '2022_', STOPROW => '2023_', LIMIT => 5}
```
Attendu : 5 lignes de l'année 2022.

**Requête 3 — Lire seulement la column family 'energy'** :
```
scan 'energy_benchmarking', {COLUMNS => ['energy'], LIMIT => 5}
```

**Requête 4 — Compter les lignes** :
```
count 'energy_benchmarking', {INTERVAL => 5000}
```
Attendu : ~23 193 lignes.

### Ce qu'il faut expliquer

> *"HBase est une base NoSQL orientée colonnes, construite au-dessus de HDFS. Contrairement à Spark ou MapReduce qui lisent des fichiers entiers, HBase permet d'accéder à une ligne spécifique en 1 à 5 millisecondes, même sur des milliards de lignes. C'est ça l'intérêt : des patterns d'accès différents pour des besoins différents."*

> *"Le design du Row Key est critique. On a choisi 'DataYear_ID' (ex: '2022_101722'). Ça permet de scanner efficacement toute une année avec STARTROW/STOPROW. Si on avait mis juste l'ID, un scan par année nécessiterait de parcourir toute la table."*

> *"On a 4 Column Families : info (identité du bâtiment), energy (consommations), emissions (GHG), location (GPS). Les colonnes d'une même famille sont stockées ensemble sur disque — si on requête seulement les émissions, HBase ne lit que la famille 'emissions'."*

---

## ÉTAPE 5 — Visualisation

### Lancer les graphiques

```bash
docker cp visualization/ hadoop-master:/root/visualization/
pip install matplotlib seaborn pandas numpy
mkdir -p /root/visualization/output
python3 /root/visualization/visualize.py
```

**Ce que vous devez voir** :

```
Chargement du CSV...
  23,193 lignes prêtes

[1/6] Bar chart Site EUI par type...
  → /root/visualization/output/01_eui_par_type.png
[2/6] Heatmap EUI quartier × année...
  → /root/visualization/output/02_heatmap_eui_quartier.png
[3/6] Scatter ENERGY STAR vs GHG...
  → /root/visualization/output/03_scatter_star_vs_ghg.png
[4/6] Pie chart Reporting Status...
  → /root/visualization/output/04_pie_reporting_status.png
[5/6] Line chart évolution temporelle...
  → /root/visualization/output/05_evolution_temporelle.png
[6/6] Box plot distribution EUI par type...
  → /root/visualization/output/06_boxplot_eui_par_type.png

==================================================
  TOUTES LES VISUALISATIONS GÉNÉRÉES !
==================================================
```

### Récupérer les images sur votre machine locale

**Depuis votre machine locale** :

```bash
docker cp hadoop-master:/root/visualization/output/ ./visualization/output/
```

### Ce qu'il faut dire sur chaque graphique

| Graphique | Ce qu'on voit | Ce qu'il faut dire |
|-----------|--------------|-------------------|
| Bar chart | Data Centers et hôpitaux ont l'EUI le plus élevé | "Le type de bâtiment est le meilleur prédicteur de consommation" |
| Heatmap | Certains quartiers restent élevés sur toutes les années | "Permet d'identifier les quartiers à cibler pour les rénovations" |
| Scatter | Corrélation négative score/GHG visible | "Un score ENERGY STAR élevé = moins d'émissions, comme attendu" |
| Pie chart | 62% Submitted, 13.6% Not Submitted | "1 bâtiment sur 7 ne déclare pas — biais potentiel dans les données" |
| Line chart | Légère baisse de la moyenne depuis 2018 | "Les politiques d'efficacité commencent à avoir un effet, mais lent" |
| Box plot | Grande dispersion dans les hôpitaux | "La médiane est plus représentative que la moyenne pour ce type" |

---

## Questions Fréquentes de la Prof — et vos réponses

**Q : Pourquoi utiliser HDFS et pas juste copier le fichier sur chaque machine ?**

> "HDFS gère automatiquement la réplication, la tolérance aux pannes, et la localité des données. Quand Hadoop lance un Mapper, il essaie de l'exécuter sur la machine qui stocke déjà le bloc correspondant — c'est le principe de 'data locality', qui évite les transferts réseau inutiles."

**Q : Quelle est la différence entre le Site EUI et le Source EUI ?**

> "Le Site EUI mesure l'énergie consommée directement dans le bâtiment. Le Source EUI inclut les pertes de production et de transport de l'énergie — par exemple, pour produire 1 kWh d'électricité dans une centrale, on consomme ~3 kWh de charbon. Le Source EUI est donc toujours plus élevé que le Site EUI."

**Q : Pourquoi Spark est plus rapide que MapReduce ?**

> "MapReduce écrit ses résultats intermédiaires sur disque entre chaque étape Map et Reduce. Spark garde tout en mémoire RAM. La RAM est environ 100 fois plus rapide que le disque. De plus, Spark construit un DAG — un plan d'exécution optimisé — et exécute plusieurs transformations en une seule passe là où MapReduce nécessiterait plusieurs jobs."

**Q : Pourquoi HBase et pas une base MySQL ?**

> "MySQL est excellent jusqu'à quelques dizaines de millions de lignes, mais la mise à l'échelle est difficile (un seul serveur). HBase est conçu pour des milliards de lignes sur des centaines de machines. De plus, HBase n'a pas de schéma fixe — on peut ajouter des colonnes à la volée sans ALTER TABLE, ce qui est utile quand le format des données évolue."

**Q : Qu'est-ce que le Combiner et pourquoi c'est important ?**

> "Le Combiner est un mini-Reducer qui tourne localement sur chaque nœud avant que les données transitent sur le réseau. Dans le Job 2, sans Combiner, chaque ligne du CSV (23 193 lignes) transiterait sur le réseau sous forme de paires (quartier, EUI). Avec le Combiner, chaque nœud envoie seulement une ligne résumée par quartier — soit ~77 quartiers au lieu de ~11 000 lignes. Ça réduit le trafic réseau d'un facteur 100."

**Q : Pourquoi il y a des valeurs manquantes dans le dataset ?**

> "C'est une obligation légale depuis 2014, mais les sanctions restent limitées. 13.6% des bâtiments ne soumettent pas leurs données (statut 'Not Submitted'). C'est un biais important : les bâtiments les plus énergivores ont potentiellement plus intérêt à ne pas déclarer. Notre analyse porte donc sur les 86% qui ont joué le jeu."

**Q : Qu'aurait-on fait différemment avec Kafka ?**

> "Actuellement notre pipeline est batch — on analyse le CSV une fois par an quand les données sont publiées. Avec Kafka, on pourrait traiter les données en temps réel dès qu'un bâtiment soumet son rapport. Spark Streaming consommerait le flux Kafka, mettrait à jour HBase immédiatement, et un tableau de bord se rafraîchirait en continu."

---

## Résumé visuel du pipeline à montrer à la prof

```
SECTION 1 — MapReduce (Java)
══════════════════════════════
CSV dans HDFS
    │
    ├─ Job 1 → Combien de bâtiments par type/année ?
    │           Pattern : Compteur avec Combiner
    │
    ├─ Job 2 → EUI moyen par quartier ?
    │           Pattern : Moyenne avec Combiner optimisé
    │
    └─ Job 3 → Top 10 GHG ?
                Pattern : Top-N avec TreeMap local


SECTION 2 — Spark (PySpark)
══════════════════════════════
CSV dans HDFS
    │
    ├─ Nettoyage (virgules, nulls, outliers) → Parquet
    │
    ├─ Spark SQL : 5 requêtes analytiques
    │
    ├─ Corrélation Pearson (âge ↔ consommation)
    │
    └─ ML : Random Forest → prédire le score ENERGY STAR


SECTION 3 — HBase + Visualisation
══════════════════════════════════
CSV → HBase (23 193 lignes)
    │   Row Key : DataYear_ID
    │   4 Column Families : info / energy / emissions / location
    │
    └─ 6 graphiques matplotlib/seaborn
        Bar chart · Heatmap · Scatter · Pie · Line · Box plot
```

---

## Checklist Avant la Soutenance

- [ ] Docker démarré sur votre machine
- [ ] Les 3 conteneurs en état "Up" (`docker-compose ps`)
- [ ] `jps` sur le master montre NameNode + ResourceManager + HMaster
- [ ] http://localhost:9870 accessible (HDFS : 2 DataNodes "In Service")
- [ ] http://localhost:8088 accessible (YARN : 2 NodeManagers actifs)
- [ ] http://localhost:16010 accessible (HBase : HMaster actif)
- [ ] CSV visible dans HDFS (`hdfs dfs -ls /user/root/energy/input/`)
- [ ] Les 3 jobs MapReduce ont tourné avec statut SUCCEEDED (visible sur http://localhost:8088)
- [ ] `spark-submit energy_analysis.py` a tourné sans erreur
- [ ] `count 'energy_benchmarking'` dans HBase shell retourne ~23 193
- [ ] Les 6 images PNG générées dans `visualization/output/`
- [ ] Vous pouvez expliquer la différence MapReduce / Spark / HBase

---

*Bonne chance pour la soutenance !*
