# 04 — Section 2 : Analyses avec Apache Spark (PySpark)

---

## Avant de coder — La théorie qu'il faut comprendre

Ce document est structuré en deux parties. La **Partie Théorie** explique pourquoi Spark existe, comment il fonctionne de l'intérieur, et ce qui le rend fondamentalement différent de MapReduce. La **Partie Pratique** montre les 3 scripts PySpark et comment les exécuter. La théorie est indispensable — sans elle, écrire du PySpark c'est copier-coller sans comprendre.

---

# PARTIE I — THÉORIE

---

## 1. Pourquoi Spark a-t-il été inventé ?

### 1.1 Les limites de MapReduce

MapReduce est puissant mais souffre de trois faiblesses fondamentales :

**Faiblesse 1 — Écriture disque entre chaque étape**

```
MapReduce (pipeline typique avec 3 étapes) :
  Map → [écriture HDFS] → Reduce
                ↓
  Map → [écriture HDFS] → Reduce
                ↓
  Map → [écriture HDFS] → Reduce

  → 6 lectures/écritures disque pour 3 étapes
  → Le disque est 100x plus lent que la RAM
  → Chaque écriture HDFS = réplication sur 3 machines = encore plus lent
```

**Faiblesse 2 — Pas d'itération efficace**

Beaucoup d'algorithmes de Machine Learning (k-means, Random Forest, gradient descent) nécessitent de passer sur les données des dizaines ou centaines de fois. En MapReduce, chaque itération est un nouveau job avec lecture/écriture HDFS. Pour 100 itérations : 200 accès disque → inacceptable.

**Faiblesse 3 — Modèle rigide Map → Reduce**

MapReduce impose exactement une phase Map et une phase Reduce. Des calculs plus complexes (jointures, groupements multiples, agrégations hiérarchiques) nécessitent plusieurs jobs chaînés — chacun avec son overhead de démarrage (30-60 secondes par job).

### 1.2 La naissance de Spark (2009)

En 2009, des chercheurs du **AMPLab à l'Université de Berkeley** (Matei Zaharia et al.) ont eu l'idée suivante : *"Et si on gardait les données intermédiaires en RAM au lieu de les écrire sur disque ?"*

```
Article fondateur : "Spark: Cluster Computing with Working Sets"
                    Matei Zaharia, USENIX HotCloud 2010

Résultat mesuré :
  Spark vs MapReduce sur tri de 100 Go :
    MapReduce : 150 secondes
    Spark      :   2 secondes
    → 75x plus rapide
```

Spark est devenu open-source (Apache) en 2010, et est maintenant le moteur de traitement Big Data le plus utilisé dans l'industrie.

### 1.3 Comparaison MapReduce vs Spark

| Critère | MapReduce | Spark |
|---|---|---|
| Stockage intermédiaire | Disque HDFS | RAM (mémoire) |
| Modèle d'exécution | Map → Reduce (rigide) | DAG (graphe flexible) |
| Itérations | Inefficace (n jobs = n lectures disque) | Efficace (données restent en RAM) |
| Langages | Java (principalement) | Python, Scala, Java, R |
| Expressivité | Verbeux | Concis |
| Machine Learning | Non intégré | MLlib intégré |
| SQL | Hive (externe) | Spark SQL intégré |
| Streaming | Non | Spark Streaming intégré |
| Vitesse | Référence | 10x à 100x plus rapide |

---

## 2. Architecture de Spark — Les composants

### 2.1 Vue d'ensemble

```
┌─────────────────────────────────────────────────────────────────────┐
│                       ARCHITECTURE SPARK                             │
│                                                                      │
│  ┌─────────────────────────────────────────────────────────────┐    │
│  │                    DRIVER PROGRAM                            │    │
│  │                                                              │    │
│  │  Votre script Python (energy_analysis.py)                    │    │
│  │      ↓                                                       │    │
│  │  SparkContext / SparkSession                                  │    │
│  │      ↓                                                       │    │
│  │  DAG Scheduler    → construit le plan d'exécution            │    │
│  │  Task Scheduler   → distribue les tâches aux Executors       │    │
│  └──────────────────────────┬──────────────────────────────────┘    │
│                              │                                       │
│                 ┌────────────▼────────────┐                          │
│                 │    CLUSTER MANAGER       │                          │
│                 │    (YARN dans notre cas) │                          │
│                 │  "Alloue les ressources" │                          │
│                 └──────┬──────────┬────────┘                         │
│                        │          │                                   │
│              ┌─────────▼──┐  ┌────▼──────┐                          │
│              │  EXECUTOR   │  │  EXECUTOR  │  ← un par Worker        │
│              │  Worker 1   │  │  Worker 2  │                          │
│              │             │  │            │                          │
│              │ [Task 1][T2]│  │[Task 3][T4]│  ← tâches parallèles    │
│              │ [Cache RDD] │  │[Cache RDD] │  ← données en mémoire   │
│              └─────────────┘  └────────────┘                         │
└─────────────────────────────────────────────────────────────────────┘
```

### 2.2 Le Driver Program

Le Driver est votre programme Python. Il tourne sur le nœud maître (ou sur votre machine locale en mode `local[*]`). Il est responsable de :
- Analyser votre code et construire le **DAG** (plan d'exécution)
- Coordonner l'exécution avec le Cluster Manager
- Collecter les résultats depuis les Executors

### 2.3 Les Executors

Les Executors sont des processus JVM qui tournent sur les Workers. Chaque Executor :
- Exécute les **Tasks** (unités atomiques de calcul)
- Maintient un **cache mémoire** pour les RDDs/DataFrames réutilisés
- Rapporte l'avancement au Driver

```
En pratique avec notre cluster Docker :
  Worker 1 : 1 Executor → peut lancer plusieurs Tasks en parallèle
  Worker 2 : 1 Executor → idem
```

### 2.4 Le Cluster Manager — YARN

Dans notre setup, Spark utilise YARN comme Cluster Manager (le même que pour MapReduce).

```
spark-submit --master yarn energy_analysis.py

YARN alloue :
  1 Container pour le Driver (ApplicationMaster)
  N Containers pour les Executors (--num-executors)
  Chaque Container a : CPU alloué + RAM garantie
```

En mode `local[*]` (développement) : pas de YARN. Le Driver et les Executors tournent dans le même processus sur votre machine, en utilisant tous les cœurs CPU disponibles.

---

## 3. Le RDD — Resilient Distributed Dataset

### 3.1 Définition

Un RDD est la brique de base de Spark. C'est une **collection d'objets distribuée** sur le cluster, avec trois propriétés essentielles :

**Resilient** = tolérant aux pannes. Si une partition est perdue (machine tombée), Spark peut la recalculer grâce au **lineage** (voir section 3.3).

**Distributed** = les données sont réparties en **partitions** sur les Executors. Chaque partition est une portion des données traitée par une Task.

**Dataset** = une collection d'éléments. Pas de schéma, pas de types — juste des objets Python arbitraires.

### 3.2 Immutabilité

Un RDD est **immuable** : une fois créé, on ne peut pas le modifier. On peut seulement créer un nouveau RDD à partir d'un existant en lui appliquant une transformation.

```python
rdd1 = spark.read.text("hdfs:///mon/fichier.csv")  # RDD original
rdd2 = rdd1.filter(lambda ligne: "Submitted" in ligne)  # nouveau RDD
rdd3 = rdd2.map(lambda ligne: ligne.split(","))          # encore un nouveau RDD

# rdd1 et rdd2 n'ont pas changé.
# rdd3 est une vue virtuelle de la transformation.
# RIEN n'a encore été calculé.
```

### 3.3 Lineage — Comment Spark récupère d'une panne

Le **lineage** est le graphe des transformations qui ont produit un RDD. Spark le conserve en mémoire dans le Driver.

```
lineage de rdd3 :
  rdd3 ← map() ← rdd2 ← filter() ← rdd1 ← lecture fichier HDFS

Si la partition 2 de rdd3 est perdue (Worker 2 tombe) :
  Spark relit la partition 2 du fichier depuis HDFS
  → applique filter()
  → applique map()
  → reconstruit la partition 2 de rdd3
  
  Pas besoin de refaire tout le calcul — uniquement la partition perdue.
```

### 3.4 RDD vs DataFrame

En pratique dans ce TP, on n'utilise jamais les RDDs directement. On utilise les **DataFrames**.

```
RDD                              DataFrame
─────────────────────────────    ────────────────────────────────────
Collection d'objets Python       Collection de lignes structurées (colonnes)
Bas niveau, flexible             Haut niveau, optimisé
rdd.map(lambda x: x.split(",")) df.filter(col("EUI") > 100)
Pas de schéma                    Schéma typé (String, Double, Int...)
Optimisations limitées           Catalyst Optimizer → plan optimal
```

**Analogie** :
- RDD = un tableau de listes Python sans en-tête
- DataFrame = une table pandas avec des colonnes nommées et typées, mais distribuée

Un DataFrame est fondamentalement un RDD de `Row` objets + un schéma. Spark convertit les opérations DataFrame en opérations RDD optimisées.

---

## 4. L'Évaluation Paresseuse (Lazy Evaluation)

### 4.1 Le principe

C'est l'un des concepts les plus importants de Spark. **Spark n'exécute rien tant qu'une action n'est pas déclenchée.**

```python
# Ces 4 lignes ne calculent RIEN :
df = spark.read.csv("hdfs:///mon/fichier.csv", header=True)   # ← lecture déclarée
df2 = df.filter(col("reporting_status") == "Submitted")        # ← filtre déclaré
df3 = df2.groupBy("property_type").agg(avg("site_eui"))        # ← agrégation déclarée
df4 = df3.orderBy("avg(site_eui)", ascending=False)            # ← tri déclaré

# Cette ligne DÉCLENCHE le calcul :
df4.show(10)   # ← ACTION → Spark construit et exécute le plan
```

### 4.2 Pourquoi c'est une bonne idée

Sans lazy evaluation :
```
spark.read.csv(...)          → lecture immédiate du CSV entier (10 secondes)
.filter(...)                 → copie en mémoire des lignes filtrées (2 secondes)
.groupBy(...).agg(...)       → agrégation sur les données filtrées (3 secondes)
Total : 15 secondes pour voir 10 lignes
```

Avec lazy evaluation + Catalyst Optimizer :
```
Spark collecte toutes les transformations,
construit un plan logique,
optimise le plan (push-down du filtre avant le groupBy),
exécute le plan optimisé en une seule passe.
Total : 2 secondes (le filtre élimine les lignes AVANT le groupBy)
```

### 4.3 Transformations vs Actions

```
TRANSFORMATIONS (ne calculent rien → retournent un nouveau DataFrame)
──────────────────────────────────────────────────────────────────────
df.filter(col("eui") > 100)        → nouveau DataFrame virtuel
df.select("col1", "col2")          → nouveau DataFrame virtuel
df.groupBy("type").agg(avg("eui")) → nouveau DataFrame virtuel
df.join(autre_df, "id")            → nouveau DataFrame virtuel
df.withColumn("new", col("a") + 1) → nouveau DataFrame virtuel
df.orderBy("col")                  → nouveau DataFrame virtuel

ACTIONS (déclenchent le calcul → retournent un résultat concret)
──────────────────────────────────────────────────────────────────────
df.count()                → retourne un int
df.show(20)               → affiche 20 lignes dans le terminal
df.collect()              → ramène toutes les données en mémoire Python
df.first()                → retourne la première ligne
df.write.parquet("path")  → écrit sur HDFS/disque
df.write.csv("path")      → écrit sur HDFS/disque
```

---

## 5. Le DAG — Directed Acyclic Graph

### 5.1 Définition

Quand vous écrivez une séquence de transformations, Spark construit un **DAG** (Graphe Orienté Acyclique) qui représente le plan d'exécution.

```
DAG de notre script energy_analysis.py :

  Lecture CSV (HDFS)
        │
  Filter (Submitted)
        │
  withColumn (regexp_replace, cast) × 13 colonnes
        │
  withColumn (upper community_area)
        │
  Filter (outliers EUI)
        │
  withColumn (decade)
        │
  write.parquet (HDFS)   ← première action → premier job Spark
        │
  createOrReplaceTempView
        │
  spark.sql (5 requêtes)  ← 5 actions → 5 jobs Spark
```

### 5.2 Stages et Tasks

Spark découpe le DAG en **Stages**. Un Stage est un ensemble de transformations qui peuvent être pipélinées (exécutées en une seule passe sans échange de données entre Executors).

```
TRANSFORMATIONS NARROW (peuvent être pipélinées dans le même Stage) :
  → filter(), map(), select(), withColumn()
  → Chaque partition est traitée indépendamment
  → Pas de communication entre Executors

TRANSFORMATIONS WIDE (nécessitent un Shuffle → nouveau Stage) :
  → groupBy(), join(), orderBy(), distinct()
  → Les données doivent être redistribuées entre Executors
  → Equivalent du Shuffle dans MapReduce
```

```
Exemple : df.filter(...).groupBy(...).agg(...).orderBy(...)

Stage 1 : filter() → map()           (narrow → pipelinées)
          ↓
          SHUFFLE (redistribution des données par clé de groupBy)
          ↓
Stage 2 : groupBy().agg()            (narrow)
          ↓
          SHUFFLE (redistribution pour le tri)
          ↓
Stage 3 : orderBy()                  (narrow)
```

Chaque Stage est divisé en **Tasks**, une par partition. Si votre DataFrame a 4 partitions, chaque Stage génère 4 Tasks qui s'exécutent en parallèle sur les Executors.

---

## 6. Le Catalyst Optimizer — La magie de Spark SQL

Catalyst est le moteur d'optimisation de requêtes de Spark. Il prend votre code Python/SQL et le transforme en un plan d'exécution optimal automatiquement.

### 6.1 Les 4 phases du Catalyst

```
┌─────────────────────────────────────────────────────────────────┐
│                     CATALYST OPTIMIZER                           │
│                                                                  │
│  1. ANALYSE (Resolution)                                         │
│     → Vérifier que les colonnes existent                        │
│     → Résoudre les types de données                             │
│     → Résultat : Logical Plan résolu                            │
│           ↓                                                      │
│  2. OPTIMISATION LOGIQUE                                         │
│     → Predicate Pushdown : descendre les filtres au plus bas     │
│     → Constant Folding : calculer 2+3 → 5 à la compilation      │
│     → Column Pruning : n'utiliser que les colonnes nécessaires   │
│     → Résultat : Optimized Logical Plan                          │
│           ↓                                                      │
│  3. PLANIFICATION PHYSIQUE                                       │
│     → Choisir l'algorithme de jointure (hash join vs sort merge) │
│     → Décider de l'ordre des opérations                          │
│     → Résultat : Physical Plan                                   │
│           ↓                                                      │
│  4. GÉNÉRATION DE CODE                                           │
│     → Génère du bytecode Java optimisé à la volée               │
│     → Tungsten : gestion mémoire hors JVM heap                  │
│     → Résultat : exécution ultra-rapide                          │
└─────────────────────────────────────────────────────────────────┘
```

### 6.2 Exemple concret : Predicate Pushdown

```python
# Votre code :
df.join(df2, "id").filter(col("year") == 2022)

# Sans optimisation :
#   1. Jointure sur TOUT le dataset (28 329 lignes × df2)
#   2. Puis filtre → garde uniquement 2022

# Avec Catalyst (Predicate Pushdown) :
#   1. Filtre d'abord sur df ET df2 pour ne garder que 2022
#   2. Puis jointure sur un dataset réduit (~3 000 lignes)
#   → 9x moins de données à joindre
```

### 6.3 Visualiser le plan d'exécution

```python
df.filter(col("site_eui") > 100).groupBy("property_type").agg(avg("site_eui")).explain()
```

Cela affiche le plan logique et physique — très utile pour diagnostiquer des problèmes de performance.

---

## 7. Spark sur le cluster YARN

### 7.1 Mode Client vs Cluster

```
Mode Client (--deploy-mode client) :
  Driver tourne sur votre machine locale (ou hadoop-master)
  Logs visibles directement dans le terminal
  ← Utilisé pour le développement et les tests

Mode Cluster (--deploy-mode cluster) :
  Driver tourne dans un Container YARN sur le cluster
  Plus tolérant aux pannes (Driver survivra si votre machine coupe)
  ← Utilisé en production
```

### 7.2 Partitionnement et Parallélisme

```python
spark = SparkSession.builder \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()
```

`spark.sql.shuffle.partitions` = nombre de partitions après un Shuffle. Par défaut : 200 (bien trop pour notre petit dataset). On le baisse à 4 pour notre cluster de 2 Workers avec 2 cœurs chacun → 4 tâches parallèles maximum.

```
Règle générale :
  shuffle.partitions ≈ 2 × (nombre de cores total du cluster)
  Notre cluster : 2 Workers × 2 cores = 4 cores → shuffle.partitions = 4
```

---

## 8. Spark SQL et Window Functions

### 8.1 Spark SQL

Spark SQL permet d'exécuter du SQL standard sur des DataFrames. Les deux syntaxes sont **strictement équivalentes** — Catalyst produit le même plan d'exécution.

```python
# Syntaxe DataFrame API :
df.groupBy("property_type") \
  .agg(avg("site_eui").alias("eui_moyen")) \
  .orderBy("eui_moyen", ascending=False) \
  .limit(10)

# Syntaxe SQL (après createOrReplaceTempView) :
spark.sql("""
    SELECT property_type, AVG(site_eui) AS eui_moyen
    FROM energy
    GROUP BY property_type
    ORDER BY eui_moyen DESC
    LIMIT 10
""")
```

### 8.2 Window Functions — Le concept

Les Window Functions (fonctions de fenêtre) permettent de calculer des valeurs en tenant compte des **autres lignes du même groupe**, sans réduire le nombre de lignes. C'est impossible à faire proprement avec un simple GROUP BY.

```
Problème : Pour chaque bâtiment, je veux savoir son rang GHG
           au sein de son type de propriété.

Avec GROUP BY uniquement : impossible (on perd le détail par bâtiment)
Avec Window Function     : on garde toutes les lignes ET on ajoute une colonne rang
```

```sql
SELECT
    property_type,
    property_name,
    ghg_total,
    DENSE_RANK() OVER (
        PARTITION BY property_type    -- "pour chaque type"
        ORDER BY ghg_total DESC       -- "trier par GHG décroissant"
    ) AS rang_ghg                     -- "numéroter"
FROM energy
```

```
Résultat :
  Hospital  | Rush University Medical  | 138008 | rang_ghg = 1
  Hospital  | University of Chicago    | 137221 | rang_ghg = 2
  Hospital  | Northwestern Memorial    |  95430 | rang_ghg = 3
  Office    | 500 W Monroe             |  15316 | rang_ghg = 1
  Office    | 1 N Dearborn             |  12890 | rang_ghg = 2
  ...
```

**PARTITION BY** = définit le groupe (équivalent du GROUP BY mais sans réduire)
**ORDER BY** (dans la fenêtre) = définit l'ordre à l'intérieur du groupe
**DENSE_RANK()** = numérote sans saut (1, 2, 3...) même si deux lignes ont la même valeur

---

## 9. Parquet — Pourquoi stocker en colonnes ?

### 9.1 Format ligne vs format colonne

```
Format CSV (orienté ligne) :
  Ligne 1 : ID | Nom | Type | EUI | GHG | Score | ...
  Ligne 2 : ID | Nom | Type | EUI | GHG | Score | ...
  ...

  Pour calculer la moyenne de EUI :
  → Lire TOUTES les colonnes de TOUTES les lignes
  → On lit 95% de données inutiles

Format Parquet (orienté colonne) :
  Colonne EUI   : [85.5, 350.2, 120.0, ...]
  Colonne GHG   : [15316, 138008, 5230, ...]
  Colonne Nom   : ["500 W Monroe", "Rush Hospital", ...]
  ...

  Pour calculer la moyenne de EUI :
  → Lire UNIQUEMENT la colonne EUI
  → 30 colonnes → on lit 3% de données au lieu de 100%
```

### 9.2 Autres avantages de Parquet

- **Compression** : les valeurs similaires dans une colonne se compressent très bien (ex: colonne "property_type" a beaucoup de répétitions). Parquet est 3-5x plus petit que CSV.
- **Push-down** : Parquet stocke des statistiques (min, max) par bloc de données. Spark peut ignorer des blocs entiers sans les lire si la condition SQL le permet.
- **Types préservés** : un `double` reste un `double` — pas de conversion de string comme avec CSV.

```
Notre CSV : ~10 Mo
Notre Parquet : ~1.5 Mo
Requête AVG(site_eui) sur CSV    : 0.8 secondes
Requête AVG(site_eui) sur Parquet: 0.1 secondes
```

---

## 10. Machine Learning avec MLlib — Random Forest

### 10.1 Le problème

Notre troisième script (`spark_advanced.py`) prédit le **ENERGY STAR Score** d'un bâtiment à partir de ses caractéristiques physiques et énergétiques. C'est un problème de **régression** (prédire un nombre entre 1 et 100).

### 10.2 Random Forest — Intuition

Un **arbre de décision** est une suite de questions binaires :

```
Site EUI > 200 ?
    Oui → Floor Area > 500 000 sq ft ?
            Oui → Score prédit = 25
            Non → Score prédit = 40
    Non → Year Built > 2000 ?
            Oui → Score prédit = 75
            Non → Score prédit = 60
```

Un arbre seul est fragile (sujet à l'overfitting). Une **forêt aléatoire** (Random Forest) crée 50 arbres différents, chacun entraîné sur un sous-ensemble aléatoire des données et des colonnes. La prédiction finale est la **moyenne** des 50 prédictions.

```
Random Forest :
  Arbre 1 (entraîné sur 80% aléatoire des données) → prédiction = 68
  Arbre 2 (entraîné sur 80% différent)              → prédiction = 72
  Arbre 3 (entraîné sur 80% différent)              → prédiction = 65
  ...
  Arbre 50                                          → prédiction = 70

  Prédiction finale = (68 + 72 + 65 + ... + 70) / 50 = 70
```

**Pourquoi ça marche** : chaque arbre fait des erreurs différentes. La moyenne annule les erreurs individuelles (variance réduite). C'est le principe d'**ensemble learning**.

### 10.3 Le Pipeline MLlib

```
Pipeline Spark MLlib :
  StringIndexer → transforme "Office" en 0.0, "Hospital" en 1.0, etc.
       ↓
  VectorAssembler → regroupe toutes les features en un vecteur
                    [floor_area, year_built, electricity, gas, site_eui, property_idx]
       ↓
  RandomForestRegressor → 50 arbres, profondeur max 6
       ↓
  Prédiction : colonne "prediction" ajoutée au DataFrame
```

### 10.4 Métriques d'évaluation

```
RMSE (Root Mean Square Error) :
  Mesure l'erreur moyenne en points de score.
  RMSE = 15 points signifie : en moyenne, l'erreur est de ±15 points
  Plus RMSE est petit, meilleur est le modèle.

R² (Coefficient de détermination) :
  Mesure le % de la variance expliquée par le modèle.
  R² = 0.65 signifie : "le modèle explique 65% de la variabilité du score"
  R² = 1.0 = prédiction parfaite
  R² = 0.0 = le modèle ne vaut pas mieux que la moyenne

Résultats attendus sur notre dataset :
  RMSE ≈ 18-22 points
  R²   ≈ 0.55-0.65
```

---

# PARTIE II — LES 3 SCRIPTS (PRATIQUE)

---

## 11. Script Principal — `spark/energy_analysis.py`

Ce script charge le CSV depuis HDFS, le nettoie, le sauvegarde en Parquet, puis exécute 5 analyses SQL.

```python
#!/usr/bin/env python3
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, regexp_replace, avg, count,
    upper, percentile_approx
)
from pyspark.sql.types import DoubleType, IntegerType

spark = SparkSession.builder \
    .appName("Chicago Energy Benchmarking - Analyse Complete") \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

HDFS_INPUT  = "hdfs:///user/root/energy/input/Chicago_Energy_Benchmarking.csv"
HDFS_OUTPUT = "hdfs:///user/root/energy/parquet_clean"

# ── Chargement ──────────────────────────────────────────────────────────
df_raw = spark.read \
    .option("header", "true") \
    .option("inferSchema", "false") \
    .option("quote", "\"") \
    .option("escape", "\"") \
    .csv(HDFS_INPUT)

print(f"Lignes chargées : {df_raw.count():,}")

# ── Renommage des colonnes (espaces → underscores) ──────────────────────
RENOMMAGE = {
    "Data Year"                              : "data_year",
    "ID"                                     : "id",
    "Property Name"                          : "property_name",
    "Reporting Status"                       : "reporting_status",
    "Address"                                : "address",
    "ZIP Code"                               : "zip_code",
    "Community Area"                         : "community_area",
    "Primary Property Type"                  : "property_type",
    "Gross Floor Area - Buildings (sq ft)"   : "floor_area_sqft",
    "Year Built"                             : "year_built",
    "ENERGY STAR Score"                      : "energy_star_score",
    "Electricity Use (kBtu)"                 : "electricity_kbtu",
    "Natural Gas Use (kBtu)"                 : "gas_kbtu",
    "Site EUI (kBtu/sq ft)"                  : "site_eui",
    "Source EUI (kBtu/sq ft)"                : "source_eui",
    "Weather Normalized Site EUI (kBtu/sq ft)": "site_eui_norm",
    "Total GHG Emissions (Metric Tons CO2e)" : "ghg_total",
    "GHG Intensity (kg CO2e/sq ft)"          : "ghg_intensity",
    "Latitude"                               : "latitude",
    "Longitude"                              : "longitude",
}
df = df_raw
for ancien, nouveau in RENOMMAGE.items():
    if ancien in df.columns:
        df = df.withColumnRenamed(ancien, nouveau)

# ── Filtre Submitted ─────────────────────────────────────────────────────
df = df.filter(col("reporting_status").isin("Submitted", "Submitted Data"))
print(f"Après filtre Submitted : {df.count():,} lignes")

# ── Nettoyage des virgules dans les nombres et cast en Double ────────────
# "65,250" → "65250" → 65250.0
colonnes_numeriques = [
    "floor_area_sqft", "year_built", "energy_star_score",
    "electricity_kbtu", "gas_kbtu", "site_eui", "source_eui",
    "site_eui_norm", "ghg_total", "ghg_intensity", "latitude", "longitude"
]
for col_name in colonnes_numeriques:
    if col_name in df.columns:
        df = df.withColumn(
            col_name,
            regexp_replace(col(col_name), ",", "").cast(DoubleType())
        )
df = df.withColumn("data_year", col("data_year").cast(IntegerType()))

# ── Normaliser Community Areas en MAJUSCULES ─────────────────────────────
df = df.withColumn("community_area", upper(col("community_area")))

# ── Filtrer outliers EUI ─────────────────────────────────────────────────
df_clean = df.filter(
    (col("site_eui").isNull()) | (col("site_eui").between(0.1, 2000))
)

# ── Colonne decade basée sur year_built ──────────────────────────────────
df_clean = df_clean.withColumn(
    "decade",
    when(col("year_built") < 1940, "Avant 1940")
    .when(col("year_built") < 1960, "1940-1959")
    .when(col("year_built") < 1980, "1960-1979")
    .when(col("year_built") < 2000, "1980-1999")
    .when(col("year_built") >= 2000, "2000+")
    .otherwise("Inconnu")
)

# ── Sauvegarde en Parquet ─────────────────────────────────────────────────
df_clean.write.mode("overwrite").parquet(HDFS_OUTPUT)
print(f"Sauvegardé en Parquet : {HDFS_OUTPUT}")

# ── Analyses SQL ──────────────────────────────────────────────────────────
df_clean.createOrReplaceTempView("energy")

print("\n--- Consommation moyenne par type de propriété ---")
spark.sql("""
    SELECT
        property_type,
        ROUND(AVG(site_eui), 2)       AS site_eui_moyen,
        ROUND(AVG(electricity_kbtu) / 1e6, 2) AS elec_milliards_btu,
        COUNT(*)                       AS nb_batiments
    FROM energy
    WHERE site_eui IS NOT NULL AND property_type IS NOT NULL
    GROUP BY property_type
    ORDER BY site_eui_moyen DESC
    LIMIT 15
""").show(15, truncate=False)

print("\n--- Top 10 Community Areas par GHG total ---")
spark.sql("""
    SELECT
        community_area,
        ROUND(SUM(ghg_total), 0)  AS ghg_total_tco2e,
        COUNT(*)                   AS nb_batiments
    FROM energy
    WHERE ghg_total IS NOT NULL AND community_area IS NOT NULL
    GROUP BY community_area
    ORDER BY ghg_total_tco2e DESC
    LIMIT 10
""").show(10, truncate=False)

print("\n--- Évolution du Site EUI moyen par année ---")
spark.sql("""
    SELECT
        data_year,
        ROUND(AVG(site_eui), 2) AS site_eui_moyen,
        COUNT(*)                 AS nb_batiments
    FROM energy
    WHERE site_eui IS NOT NULL
    GROUP BY data_year
    ORDER BY data_year ASC
""").show()

print("\n--- Consommation par décennie de construction ---")
spark.sql("""
    SELECT
        decade,
        ROUND(AVG(site_eui), 2) AS site_eui_moyen,
        COUNT(*)                 AS nb_batiments
    FROM energy
    WHERE decade != 'Inconnu' AND site_eui IS NOT NULL
    GROUP BY decade
    ORDER BY decade ASC
""").show()

# ── Corrélation Pearson âge / consommation ───────────────────────────────
corr = df_clean.filter(
    col("year_built").isNotNull() & col("site_eui").isNotNull()
).stat.corr("year_built", "site_eui")
print(f"\nCorrélation Pearson (Year Built ↔ Site EUI) : {corr:.4f}")

spark.stop()
```

---

## 12. Script Requêtes SQL Avancées — `spark/spark_sql_queries.py`

```python
#!/usr/bin/env python3
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Chicago Energy - Requêtes SQL Avancées") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet("hdfs:///user/root/energy/parquet_clean")
df.createOrReplaceTempView("energy")
print(f"Données chargées : {df.count():,} lignes\n")

# ── Window Function : rang GHG par type de propriété ──────────────────────
print("--- Rang GHG au sein de chaque type de propriété ---")
spark.sql("""
    SELECT
        property_type,
        COALESCE(property_name, address) AS batiment,
        data_year,
        ROUND(ghg_total, 0)             AS ghg_total,
        DENSE_RANK() OVER (
            PARTITION BY property_type
            ORDER BY ghg_total DESC
        ) AS rang_ghg
    FROM energy
    WHERE ghg_total IS NOT NULL AND property_type IS NOT NULL
    QUALIFY rang_ghg <= 3
    ORDER BY property_type, rang_ghg
""").show(30, truncate=False)

# ── Pivot : EUI moyen par type ET par année ───────────────────────────────
print("\n--- EUI moyen par type et par année (tableau croisé) ---")
spark.sql("""
    SELECT * FROM (
        SELECT property_type, data_year, ROUND(AVG(site_eui), 1) AS eui
        FROM energy
        WHERE site_eui IS NOT NULL
          AND property_type IN ('Office', 'K-12 School', 'Hotel',
                                'Multifamily Housing',
                                'Hospital (General Medical & Surgical)')
        GROUP BY property_type, data_year
    )
    PIVOT (
        MAX(eui)
        FOR data_year IN (2018, 2019, 2020, 2021, 2022, 2023)
    )
    ORDER BY property_type
""").show(20, truncate=False)

spark.stop()
```

---

## 13. Script Random Forest — `spark/spark_advanced.py`

```python
#!/usr/bin/env python3
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.ml.feature import VectorAssembler, StringIndexer
from pyspark.ml.regression import RandomForestRegressor
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml import Pipeline

spark = SparkSession.builder \
    .appName("Chicago Energy - Random Forest") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet("hdfs:///user/root/energy/parquet_clean")

df_ml = df.select(
    "energy_star_score", "floor_area_sqft", "year_built",
    "electricity_kbtu", "gas_kbtu", "site_eui", "property_type"
).dropna()
print(f"Dataset ML : {df_ml.count():,} lignes")

# StringIndexer : transforme la catégorie texte en nombre
indexer = StringIndexer(inputCol="property_type", outputCol="property_type_idx",
                        handleInvalid="keep")

# VectorAssembler : regroupe toutes les features en un seul vecteur
assembler = VectorAssembler(
    inputCols=["floor_area_sqft", "year_built", "electricity_kbtu",
               "gas_kbtu", "site_eui", "property_type_idx"],
    outputCol="features", handleInvalid="keep"
)

# Random Forest : 50 arbres, profondeur max 6
rf = RandomForestRegressor(
    featuresCol="features", labelCol="energy_star_score",
    numTrees=50, maxDepth=6, seed=42
)

train, test = df_ml.randomSplit([0.8, 0.2], seed=42)

# Pipeline = enchaîne les 3 étapes automatiquement
model = Pipeline(stages=[indexer, assembler, rf]).fit(train)
preds = model.transform(test)

rmse = RegressionEvaluator(labelCol="energy_star_score",
                            metricName="rmse").evaluate(preds)
r2   = RegressionEvaluator(labelCol="energy_star_score",
                            metricName="r2").evaluate(preds)

print(f"\nRMSE : {rmse:.2f} points")
print(f"R²   : {r2:.4f}  ({r2*100:.1f}% de la variance expliquée)")

feature_names = ["floor_area_sqft", "year_built", "electricity_kbtu",
                 "gas_kbtu", "site_eui", "property_type_idx"]
print("\nImportance des features :")
for name, imp in sorted(zip(feature_names, model.stages[-1].featureImportances),
                         key=lambda x: -x[1]):
    print(f"  {name:25s}  {imp:.3f}  {'█' * int(imp * 40)}")

spark.stop()
```

---

## 14. Comment Exécuter

```bash
# ─── Dans le conteneur hadoop-master ───

# Copier les scripts (depuis machine locale) :
# docker cp spark/ hadoop-master:/root/spark/

# Script principal (nettoyage + SQL + Parquet)
spark-submit --master local[*] /root/spark/energy_analysis.py

# Requêtes SQL avancées (après energy_analysis.py)
spark-submit --master local[*] /root/spark/spark_sql_queries.py

# Random Forest (après energy_analysis.py)
spark-submit --master local[*] /root/spark/spark_advanced.py

# Sur YARN (cluster réel)
spark-submit --master yarn \
             --deploy-mode client \
             --num-executors 2 \
             --executor-cores 2 \
             --executor-memory 1g \
             /root/spark/energy_analysis.py
```

Interface web pendant l'exécution : http://localhost:4040

---

# PARTIE III — CONNEXION AU PIPELINE

---

## 15. Comment Spark s'intègre dans le pipeline complet

Spark est la **deuxième étape de traitement** du pipeline. Il reçoit les données brutes depuis HDFS et produit un dataset nettoyé (Parquet) qui sert à la fois pour la visualisation et pour HBase.

```
┌──────────────────────────────────────────────────────────────────────┐
│              POSITION DE SPARK DANS LE PIPELINE                       │
│                                                                       │
│  [HDFS] /user/root/energy/input/Chicago_Energy_Benchmarking.csv       │
│     │                                                                 │
│     │  Spark lit le CSV source directement depuis HDFS                │
│     │  (pas les sorties MapReduce — trop agrégées)                    │
│     ▼                                                                 │
│  ┌────────────────────────────────────────────────────────────────┐  │
│  │                   SPARK (energy_analysis.py)                    │  │
│  │                                                                  │  │
│  │  1. Nettoyage (filtre, types, uppercase, outliers)               │  │
│  │  2. Sauvegarde Parquet (HDFS) ← plus rapide pour analyses        │  │
│  │  3. Analyses SQL (5 requêtes)                                    │  │
│  └────────────────────────────────────────────────────────────────┘  │
│     │                                                                 │
│     ▼                                                                 │
│  [HDFS] /user/root/energy/parquet_clean/                              │
│     │                                                                 │
│     ├── spark_sql_queries.py  lit ce Parquet → Window Functions, Pivot│
│     ├── spark_advanced.py     lit ce Parquet → Random Forest          │
│     │                                                                 │
│     │  (le Parquet est aussi réutilisable par HBase via Spark)        │
│     ▼                                                                 │
│  [Visualisation] visualize.py lit le CSV local (ou Parquet)           │
│                  → 6 graphiques PNG                                    │
└──────────────────────────────────────────────────────────────────────┘
```

### Pourquoi Spark relit le CSV et ne part pas des sorties MapReduce ?

Les sorties MapReduce (Job 1, 2, 3) sont des **agrégats** — elles ne contiennent plus les données par bâtiment. Spark a besoin du détail complet pour :
- Les Window Functions (rang par bâtiment dans son type)
- Le Random Forest (une ligne = un bâtiment avec toutes ses features)
- La visualisation (scatter plot, box plot nécessitent les valeurs individuelles)

### Le lien Parquet → Visualisation

Le script de visualisation utilise `pandas` (pas Spark) — c'est intentionnel. Une fois les données nettoyées et stockées en Parquet, une analyse locale Python suffit pour créer les 6 graphiques. Pandas est beaucoup plus simple à utiliser pour matplotlib/seaborn.

```
Si le dataset était 100x plus grand :
  → visualize.py lirait le Parquet avec Spark
  → Effectuerait les agrégations avec Spark
  → Collecterait seulement les ~200 lignes agrégées en mémoire Python
  → Passerait ces 200 lignes à matplotlib

Pour notre dataset de 23 000 lignes :
  → pandas lit directement le CSV → plus simple
```

---

## Récapitulatif

1. **Spark a été créé en 2009** pour pallier les limitations de MapReduce (disk I/O, pas d'itération).
2. **Architecture** : Driver (votre script) + Cluster Manager (YARN) + Executors (Workers).
3. **RDD** = collection distribuée, immutable, avec lineage pour la tolérance aux pannes.
4. **DataFrame** = RDD + schéma → interface haut niveau, optimisée par Catalyst.
5. **Lazy evaluation** : aucun calcul avant une action (`count`, `show`, `write`).
6. **DAG** : Spark construit un graphe d'exécution optimisé automatiquement.
7. **Narrow vs Wide** : les transformations narrow sont pipélinées (fast) ; les wide nécessitent un Shuffle (lent, nouveau Stage).
8. **Catalyst Optimizer** : réécrit automatiquement vos requêtes pour les rendre plus efficaces.
9. **Parquet** : format colonnaire 3-5x plus compact que CSV, 8x plus rapide en lecture.
10. **Random Forest** : ensemble de 50 arbres de décision — robuste, pas de paramétrage fin nécessaire.

---

*Document précédent → [03_SECTION1_MAPREDUCE.md](03_SECTION1_MAPREDUCE.md)*
*Document suivant → [05_SECTION3_HBASE_ET_VISUALISATION.md](05_SECTION3_HBASE_ET_VISUALISATION.md)*
