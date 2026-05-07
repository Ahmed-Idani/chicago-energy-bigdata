# Chicago Energy Benchmarking — TP Big Data

Pipeline Big Data complet sur le dataset de benchmarking énergétique de la ville de Chicago (2014-2023).

---

## Dataset

> **Télécharger le dataset :**
> [Chicago Energy Benchmarking — Chicago Data Portal](https://data.cityofchicago.org/Environment-Sustainable-Development/Chicago-Energy-Benchmarking/xq83-jr8c/about_data)
>
> Cliquer sur **Export → CSV** et placer le fichier dans `data/`.

| Propriété | Valeur |
|-----------|--------|
| Source | [Chicago Data Portal](https://data.cityofchicago.org/Environment-Sustainable-Development/Chicago-Energy-Benchmarking/xq83-jr8c/about_data) |
| Fichier | `data/Chicago_Energy_Benchmarking_20260507.csv` |
| Lignes | 28 329 enregistrements |
| Colonnes | 30 |
| Années | 2014 → 2023 |
| Lignes exploitables | ~23 193 (statut "Submitted") |
| Site EUI moyen | 95.7 kBtu/sq ft |

---

## Pipeline

```
┌──────────────────────────────────────────────────────────────────────────┐
│                         PIPELINE BIG DATA                                │
│                                                                          │
│  [CSV local]                                                             │
│      │                                                                   │
│      │  docker cp  +  hdfs dfs -put                                      │
│      ▼                                                                   │
│  ╔══════════════════════════════════════════════════════════════════╗    │
│  ║                          HDFS                                    ║    │
│  ║   /user/root/energy/input/Chicago_Energy_Benchmarking.csv        ║    │
│  ║   /user/root/energy/parquet_clean/   (généré par Spark)          ║    │
│  ╚══════════════╤════════════════════════════╤═══════════════════════╝    │
│                 │                            │                            │
│         ┌───────▼────────┐          ┌────────▼────────┐                  │
│         │   MapReduce    │          │      Spark       │                  │
│         │   (Java)       │          │    (PySpark)     │                  │
│         │                │          │                  │                  │
│         │ Job 1          │          │ Nettoyage CSV    │                  │
│         │  Comptage      │          │ → Parquet        │                  │
│         │  par type      │          │                  │                  │
│         │  et année      │          │ Spark SQL :      │                  │
│         │                │          │  - EUI par type  │                  │
│         │ Job 2          │          │  - Top quartiers │                  │
│         │  Moyenne EUI   │          │  - Évolution     │                  │
│         │  par quartier  │          │    temporelle    │                  │
│         │  (+ Combiner)  │          │  - Élec vs Gaz   │                  │
│         │                │          │                  │                  │
│         │ Job 3          │          │ ML (optionnel) : │                  │
│         │  Top-10 GHG    │          │  Random Forest   │                  │
│         │  (TreeMap)     │          │  → prédiction    │                  │
│         │                │          │    Energy Star   │                  │
│         └───────┬────────┘          └────────┬─────────┘                  │
│                 │                            │                            │
│                 └──────────────┬─────────────┘                            │
│                                │                                          │
│                         ┌──────▼──────┐                                   │
│                         │    HBase    │                                    │
│                         │            │                                    │
│                         │ Table :    │                                    │
│                         │ energy_    │                                    │
│                         │ benchmarking│                                   │
│                         │            │                                    │
│                         │ Row Key :  │                                    │
│                         │ DataYear_ID│                                    │
│                         │            │                                    │
│                         │ Families : │                                    │
│                         │  info      │                                    │
│                         │  energy    │                                    │
│                         │  emissions │                                    │
│                         │  location  │                                    │
│                         └──────┬─────┘                                    │
│                                │                                          │
│                         ┌──────▼──────┐                                   │
│                         │Visualisation│                                   │
│                         │  (Python)   │                                   │
│                         │            │                                    │
│                         │ 6 graphiques│                                   │
│                         │   .png      │                                   │
│                         └────────────┘                                    │
└──────────────────────────────────────────────────────────────────────────┘
```

---

## Architecture du Cluster

```
[Machine locale]
      │
      │  docker-compose up -d
      │
      ├─── hadoop-master  (NameNode + ResourceManager + HMaster + Spark)
      │         ports : 9870 (HDFS UI) · 8088 (YARN UI) · 16010 (HBase UI)
      │
      ├─── hadoop-worker1  (DataNode + NodeManager)
      │
      └─── hadoop-worker2  (DataNode + NodeManager)

Image Docker : liliasfaxi/hadoop-cluster:latest
Stack        : Hadoop 3.3.6 · Spark 3.5.0 · HBase 2.5.8 · Java 8 · Python 3
```

---

## Démarrage Rapide

### 1. Démarrer le cluster et charger le CSV

```bash
bash scripts/start_cluster.sh
```

Ce script : démarre Docker → lance HDFS + YARN + HBase → copie le CSV dans HDFS.

### 2. Entrer dans le master

```bash
docker exec -it hadoop-master bash
```

### 3. Section 1 — MapReduce (3 jobs Java)

```bash
# Copier les sources dans le conteneur (depuis votre machine locale)
docker cp mapreduce/ hadoop-master:/root/mapreduce/

# Dans le conteneur
bash /root/mapreduce/compile_and_run.sh
```

| Job | Question | Sortie HDFS |
|-----|----------|-------------|
| Job 1 | Combien de bâtiments par type et par année ? | `/user/root/energy/output_job1` |
| Job 2 | Site EUI moyen par Community Area ? | `/user/root/energy/output_job2` |
| Job 3 | Top 10 bâtiments les plus polluants (GHG) ? | `/user/root/energy/output_job3` |

```bash
# Lire les résultats
hdfs dfs -cat /user/root/energy/output_job1/part-r-00000
hdfs dfs -cat /user/root/energy/output_job2/part-r-00000
hdfs dfs -cat /user/root/energy/output_job3/part-r-00000
```

### 4. Section 2 — Spark (PySpark)

```bash
# Copier les scripts (depuis votre machine locale)
docker cp spark/ hadoop-master:/root/spark/

# Analyse principale (nettoyage + Spark SQL)
spark-submit --master local[*] /root/spark/energy_analysis.py

# Requêtes SQL avancées (Window Functions, pivot)
spark-submit --master local[*] /root/spark/spark_sql_queries.py

# ML : prédiction du score ENERGY STAR (Random Forest)
spark-submit --master local[*] /root/spark/spark_advanced.py
```

### 5. Section 3 — HBase

```bash
# Copier les fichiers (depuis votre machine locale)
docker cp hbase/ hadoop-master:/root/hbase/

# Créer la table HBase
bash /root/hbase/create_table.sh

# Charger le CSV dans HBase (nécessite happybase)
pip install happybase
hbase thrift start &
sleep 5
python3 /root/hbase/load_data.py

# Requêtes HBase
bash /root/hbase/query_data.sh
```

### 6. Visualisation

```bash
# Copier le script (depuis votre machine locale)
docker cp visualization/ hadoop-master:/root/visualization/

pip install matplotlib seaborn pandas numpy
python3 /root/visualization/visualize.py

# Récupérer les images sur votre machine locale
docker cp hadoop-master:/root/visualization/output/ ./visualization/output/
```

Graphiques générés dans `visualization/output/` :

| Fichier | Description |
|---------|-------------|
| `01_eui_par_type.png` | Bar chart — Site EUI moyen par type de propriété |
| `02_heatmap_eui_quartier.png` | Heatmap — EUI par Community Area × année |
| `03_scatter_star_vs_ghg.png` | Scatter — ENERGY STAR Score vs GHG Emissions |
| `04_pie_reporting_status.png` | Pie chart — Répartition des statuts de déclaration |
| `05_evolution_temporelle.png` | Line chart — Évolution 2014→2023 |
| `06_boxplot_eui_par_type.png` | Box plot — Distribution du Site EUI par type |

### 7. Arrêter le cluster

```bash
bash scripts/stop_cluster.sh
```

---

## Structure du Projet

```
chicago-energy-bigdata/
├── docker-compose.yml
├── data/
│   └── Chicago_Energy_Benchmarking_20260507.csv
├── docs/
│   ├── 00_INTRODUCTION_BIGDATA.md       ← 5V, HDFS, MapReduce, Spark, HBase
│   ├── 01_ARCHITECTURE_ET_SETUP.md      ← Démarrage cluster, commandes
│   ├── 02_COMPRENDRE_LE_DATASET.md      ← Colonnes, qualité, questions analytiques
│   ├── 03_SECTION1_MAPREDUCE.md         ← 3 jobs Java commentés
│   ├── 04_SECTION2_SPARK.md             ← PySpark, Spark SQL
│   ├── 05_SECTION3_HBASE_ET_VISUALISATION.md
│   └── 06_SYNTHESE_ET_CONCLUSION.md
├── mapreduce/
│   ├── src/            Job 1 (EnergyMapper, EnergyReducer, EnergyDriver)
│   ├── src_job2/       Job 2 (AvgEUIMapper, AvgEUICombiner, AvgEUIReducer, AvgEUIDriver)
│   ├── src_job3/       Job 3 (TopNMapper, TopNReducer, TopNDriver)
│   └── compile_and_run.sh
├── spark/
│   ├── energy_analysis.py      ← nettoyage + analyses + Parquet
│   ├── spark_sql_queries.py    ← requêtes avancées + Window Functions
│   └── spark_advanced.py       ← ML Random Forest
├── hbase/
│   ├── create_table.sh
│   ├── load_data.py
│   └── query_data.sh
├── visualization/
│   └── visualize.py            ← 6 graphiques matplotlib/seaborn
└── scripts/
    ├── start_cluster.sh        ← démarre tout
    ├── stop_cluster.sh
    ├── upload_to_hdfs.sh
    └── clean_csv.py
```

---

## Résultats Clés

**Top 3 bâtiments les plus polluants (GHG réels du dataset) :**

| Rang | Bâtiment | Type | Émissions |
|------|----------|------|-----------|
| 1 | Digital Lakeside | Data Center | 185 162 tCO2e |
| 2 | Digital Lakeside | Data Center | 173 706 tCO2e |
| 3 | Rush University Medical Center | Hôpital | 138 008 tCO2e |

**Top 3 Community Areas par Site EUI moyen :**

| Quartier | EUI moyen | Nb bâtiments |
|----------|-----------|--------------|
| HERMOSA | 359 kBtu/sq ft | 45 |
| PULLMAN | 350 kBtu/sq ft | 62 |
| DOUGLAS | 248 kBtu/sq ft | 331 |

---

## Interfaces Web (cluster démarré)

| Service | URL |
|---------|-----|
| HDFS NameNode | http://localhost:9870 |
| YARN ResourceManager | http://localhost:8088 |
| HBase Master | http://localhost:16010 |
| Spark Application | http://localhost:4040 *(pendant un job)* |

---

## Documentation Complète

Lire les fichiers dans `docs/` dans l'ordre numérique, en commençant par `00_INTRODUCTION_BIGDATA.md`.
